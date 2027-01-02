#![cfg(feature = "database-contract-tests")]

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, PendingCompactionConfig,
        CompactionArchive, CompactionHookNote, CompactionOperation,
        CompactionResult, CompactionScope, CompactionStore, CompactionTrigger,
        CreateSessionWithBackground, CreationBackground, LeaseStatus, LeaseStore, LeaseToken,
        MessageAdmission, NewSession, PreparedUserMessage, ProductSource, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunPurpose, RunRowKind,
        RunSnapshot, RunVersion, RunWriteGuard, ScheduledAdmission, ScheduledAdmissionStore,
        SessionAdmission, StopAgent, StopOutcome, StopStore, StoreError,
        compaction::CompactionInput,
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const BUDGET: Duration = Duration::from_secs(5);
const AGENT: &str = "main";
const RUN: &str = "compaction-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "mysql-compaction-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct Fixture {
    worker: MysqlProvider,
    peer: MysqlProvider,
    observer: MySqlConnection,
    session: String,
    token: LeaseToken,
    opened: RunSnapshot,
    config: Map<String, Value>,
}

impl Fixture {
    async fn new(options: MySqlConnectOptions) -> Self {
        let worker = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut observer = MySqlConnection::connect_with(&options).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-11-01')")
            .bind(PRODUCT.product_id).execute(&mut observer).await.unwrap();
        let background = CreationBackground::new(vec![
            json!({"role": "user", "content": "fold this"}),
            json!({"role": "user", "content": "retain this"}),
        ])
        .unwrap();
        let SessionAdmission::Created(session) = peer
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                background,
            )
            .await
            .unwrap()
        else {
            panic!("expected a new test session")
        };
        let config = Map::new();
        submit(&peer, &session, "initial").await;
        let token = worker
            .acquire_lease(&session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = worker
            .open_run(&session, AGENT, RUN, &token)
            .await
            .unwrap()
            .unwrap()
            .snapshot;
        Self {
            worker,
            peer,
            observer,
            session,
            token,
            opened,
            config,
        }
    }

    async fn count(&mut self, statement: &str) -> i64 {
        query_scalar(statement)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }
}

async fn with_mysql<Fut>(test: impl FnOnce(Fixture) -> Fut + Send + 'static)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require a private MySQL fixture")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_compaction_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move { test(Fixture::new(scoped).await).await }).await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. The session's first product input is the one that declares its
/// configuration, so every input the fixture sends carries it.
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

/// One product input through the current entry (`POST /sessions/inputs/submit`):
/// the body is the request number, the configuration a complete declaration.
async fn submit(peer: &MysqlProvider, session: &str, request_id: &str) -> ScheduledAdmission {
    let (_, scheduled) = peer
        .submit_pending_message(PreparedUserMessage {
            agent_id: "",
            config: &declaration(),
            ..input(session, request_id, &Map::new())
        })
        .await
        .unwrap();
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
    scheduled
}

fn input<'a>(
    session: &'a str,
    request_id: &'a str,
    config: &'a Map<String, Value>,
) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id: session,
        agent_id: AGENT,
        request_id,
        body: request_id,
        title: None,
        config,
        metadata: None,
    }
}

fn scope<'a>(
    session: &'a str,
    token: &'a LeaseToken,
    expected: RunVersion,
    step: u64,
) -> CompactionScope<'a> {
    CompactionScope {
        product_id: PRODUCT.product_id,
        session_id: session,
        agent_id: AGENT,
        run_id: RUN,
        lease: token,
        expected,
        step,
    }
}

fn operation(
    step: u64,
    trigger: CompactionTrigger,
    intent_through: Option<u64>,
) -> CompactionOperation {
    CompactionOperation {
        operation_id: format!("{RUN}:{step}:1"),
        trigger,
        intent_through,
        hook_notes: vec![CompactionHookNote {
            id: "keep".into(),
            text: "fixture note".into(),
        }],
        hook_applied: Vec::new(),
    }
}

fn guard() -> RunWriteGuard {
    RunWriteGuard::unrestricted()
}

fn failed() -> CompactionResult {
    CompactionResult::Failed {
        reason: "archive fixture unavailable".into(),
        model: None,
        usage: None,
    }
}

// @proves CP-09 R-01 L-05
#[tokio::test]
async fn mysql_release_keeps_a_registered_compaction_for_the_takeover() {
    // CP-09: a Run that ends while it holds a registered compaction hands the
    // operation to its successor. Releasing the credential expires the claim
    // and leaves the lease row with its registration. The registration names
    // its producer, so the successor does not confirm it as its own; the
    // successor consumes it on the Stop path, which owns the replacement
    // lease and reads the declaration the row kept.
    with_mysql(async |mut test| {
        let session = test.session.clone();
        let lease = test.token.clone();
        let original = scope(&session, &lease, test.opened.version, 0);
        let operation = operation(0, CompactionTrigger::Predictive, None);
        test.worker.begin_compaction(original, &operation, guard()).await.unwrap();
        assert!(test.worker.confirm_compaction_started(original, &operation).await.unwrap());

        assert!(
            test.worker.release_lease(&session, AGENT, &lease).await.unwrap(),
            "the holder releases a registered claim"
        );
        assert!(!test.worker.release_lease(&session, AGENT, &lease).await.unwrap());
        let registration: Option<Option<String>> = query_scalar(
            "SELECT compaction FROM lease WHERE session_id = ? AND agent_id = ? AND product_id = ?",
        )
        .bind(&session).bind(AGENT).bind(PRODUCT.product_id)
        .fetch_optional(&mut test.observer).await.unwrap();
        assert!(
            registration.is_some_and(|value| value.is_some()),
            "the lease row keeps the registration for the takeover"
        );
        assert!(matches!(
            test.worker.lease_status(&session, AGENT, &lease).await.unwrap(),
            LeaseStatus::Lost
        ));

        let takeover = test.peer.acquire_lease(&session, AGENT, "takeover").await.unwrap().unwrap().token;
        let resumed = CompactionScope { lease: &takeover, ..original };
        // The registration names the producer that declared it: the successor
        // is not that producer, and reading it as its own answers `false`.
        assert!(!test.peer.confirm_compaction_started(resumed, &operation).await.unwrap());
        // The Stop path owns the replacement lease and consumes the handover
        // the release left on the row.
        let outcome = test.peer.stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &session,
            agent_id: AGENT,
            holder: "stopper",
        }).await.unwrap();
        assert!(matches!(outcome, StopOutcome::Accepted { .. }), "{outcome:?}");
        // The Stop consumed the handover itself: it committed the interrupted
        // outcome of the registered operation and cleared the registration
        // (`interrupt_compaction_for_stop`). A Stop that merely ended the Run
        // would leave neither the interrupted fact nor clear the row.
        let contents: Vec<String> = query_scalar(
            "SELECT content COLLATE utf8mb4_0900_ai_ci FROM journal
             WHERE session_id = ? AND agent_id = ? AND product_id = ? AND run_id = ?
               AND type = 'context.compaction'
             ORDER BY seq",
        )
        .bind(&session).bind(AGENT).bind(PRODUCT.product_id).bind(RUN)
        .fetch_all(&mut test.observer).await.unwrap();
        let interrupted: Vec<Value> = contents.iter()
            .map(|content| serde_json::from_str(content).unwrap())
            .collect();
        assert_eq!(interrupted.len(), 1, "exactly one compaction outcome: {interrupted:?}");
        assert_eq!(interrupted[0]["outcome"], "interrupted");
        assert_eq!(interrupted[0]["operation_id"], operation.operation_id, "the handed-over operation");
        // The registration is cleared; the Run's release then deleted the row.
        let registered: i64 = query_scalar(
            "SELECT COUNT(*) FROM lease
             WHERE session_id = ? AND agent_id = ? AND product_id = ? AND compaction IS NOT NULL",
        )
        .bind(&session).bind(AGENT).bind(PRODUCT.product_id)
        .fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(registered, 0, "no lease row still carries the registration");
        let rows: i64 = query_scalar(
            "SELECT COUNT(*) FROM lease WHERE session_id = ? AND agent_id = ? AND product_id = ?",
        )
        .bind(&session).bind(AGENT).bind(PRODUCT.product_id)
        .fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(rows, 0, "the Run's release deleted the row once it carried nothing");
    })
    .await;
}

// @proves V-10 V-17
#[tokio::test]
async fn mysql_compaction_publishes_exact_cut_and_receipt_after_a_rolled_back_attempt() {
    with_mysql(async |mut test| {
        let session = test.session.clone();
        let lease = test.token.clone();
        assert!(test.opened.archive_directory_known_empty);
        let scope = scope(&session, &lease, test.opened.version, 0);
        let operation = operation(0, CompactionTrigger::Predictive, None);
        assert!(!test.peer.confirm_compaction_started(scope, &operation).await.unwrap());
        test.worker.begin_compaction(scope, &operation, guard()).await.unwrap();
        assert!(test.peer.confirm_compaction_started(scope, &operation).await.unwrap());
        let cut = test.opened.context_coordinates[1];
        assert_eq!((cut.seq, cut.idx), (1, 1));
        let result = CompactionResult::Completed {
            name: "Fixture compaction".into(),
            description: None,
            cut, summary: "fixture summary".into(), model: None, usage: None,
            archive: CompactionArchive { device_id: "fixture-device".into(), path: "/fixture/.anywhere/compaction/history.md".into() },
            message: json!({"role": "system-reminder", "kind": "context_compacted", "title": "上下文已压缩",
                "content": "fixture reminder", "timestamp": 0, "metadata": {}}),
        };
        test.observer.execute(raw_sql("CREATE TRIGGER reject_outcome BEFORE INSERT ON journal FOR EACH ROW
            BEGIN IF NEW.type = 'context.compaction' THEN SIGNAL SQLSTATE '45000'; END IF; END")).await.unwrap();
        assert!(matches!(test.worker.commit_compaction(scope, &operation, &result, guard()).await, Err(StoreError::Backend(_))));
        assert_eq!(test.count("SELECT COUNT(*) FROM view_context WHERE state = 'folded'").await, 0);
        assert!(test.peer.confirm_compaction_started(scope, &operation).await.unwrap());
        assert_eq!(test.peer.confirm_compaction(scope, &operation, &result).await.unwrap(), None);
        test.observer.execute("DROP TRIGGER reject_outcome").await.unwrap();
        submit(&test.peer, &session, "concurrent").await;
        let committed = test.worker.commit_compaction(scope, &operation, &result, guard()).await.unwrap();
        assert!(committed.previous.revision > scope.expected.revision);
        assert_eq!(committed.version.journal_seq, scope.expected.journal_seq + 1);
        assert_eq!(committed.state.count, 1);
        let archives = test.peer.read_compaction_archives(PRODUCT.product_id, &session, AGENT, RUN, 50).await.unwrap().entries;
        assert_eq!(archives.len(), 1);
        assert_eq!(archives[0].archive_name, "Fixture compaction");
        assert_eq!(archives[0].archive_uri, "file://fixture-device/fixture/.anywhere/compaction/history.md");
        assert!(archives[0].occurred_at > 0.0);
        let projection = committed.projection.unwrap();
        assert_eq!(projection.retained, test.opened.context_coordinates[1..]);
        assert_eq!(projection.summary.coordinate.seq, committed.version.journal_seq);
        assert_eq!(projection.reminder.coordinate.idx, 1);
        let snapshot = test.peer.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap();
        assert!(!snapshot.archive_directory_known_empty);
        assert_eq!(snapshot.context[0]["role"], "summary-info");
        assert_eq!(snapshot.context[1]["content"], "retain this");
        assert_eq!(snapshot.context_coordinates[1], cut);
        assert_eq!(test.count("SELECT COUNT(*) FROM view_context WHERE state = 'folded' AND message IS NULL").await, 1);
        assert_eq!(test.count("SELECT COUNT(*) FROM journal WHERE type = 'context.compaction'
            AND JSON_UNQUOTE(JSON_EXTRACT(content, '$.archive.device_id')) = 'fixture-device'").await, 1);
        test.observer.execute("RENAME TABLE journal TO fixture_journal").await.unwrap();
        let confirmed = test.peer.confirm_compaction(scope, &operation, &result).await;
        test.observer.execute("RENAME TABLE fixture_journal TO journal").await.unwrap();
        assert_eq!(confirmed.unwrap(), Some(committed.version));
        assert!(matches!(test.peer.confirm_compaction(scope, &operation, &failed()).await, Err(StoreError::RequestConflict)));
    }).await;
}

#[tokio::test]
async fn mysql_compaction_confirmation_uses_the_subjects_predecessor() {
    with_mysql(async |mut fixture| {
        let original = scope(&fixture.session, &fixture.token, fixture.opened.version, 0);
        let operation = operation(0, CompactionTrigger::Predictive, None);
        let result = failed();
        fixture.worker.begin_compaction(original, &operation, guard()).await.unwrap();
        let other_seq = i64::try_from(original.expected.journal_seq + 1).unwrap();
        let mut fixture_write = fixture.observer.begin().await.unwrap();
        assert_eq!(query("UPDATE view_agent SET journal_head = ?
                           WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(other_seq).bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
            .execute(&mut *fixture_write).await.unwrap().rows_affected(), 1);
        assert_eq!(query("INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
                           SELECT session_id, 'other-agent', ?, type, occurred_at, format_version, content, content_digest, product_id
                           FROM journal WHERE session_id = ? AND agent_id = ? AND seq = 1")
            .bind(other_seq).bind(&fixture.session).bind(AGENT)
            .execute(&mut *fixture_write).await.unwrap().rows_affected(), 1);
        fixture_write.commit().await.unwrap();

        let receipt = fixture.worker.commit_compaction(original, &operation, &result, guard()).await.unwrap();
        let version = receipt.version;
        assert_eq!(version.journal_seq, original.expected.journal_seq + 2);
        assert_eq!(fixture.peer.confirm_compaction(original, &operation, &result).await.unwrap(), Some(version));
        let wrong = CompactionScope {
            expected: RunVersion { journal_seq: version.journal_seq - 1, ..original.expected },
            ..original
        };
        assert!(matches!(fixture.peer.confirm_compaction(wrong, &operation, &result).await,
            Err(StoreError::RequestConflict)));
    }).await;
}

#[tokio::test]
async fn mysql_compaction_rejects_expired_lease_and_reuses_the_operation_after_takeover() {
    with_mysql(async |mut test| {
        let old = scope(&test.session, &test.token, test.opened.version, 0);
        let operation = operation(0, CompactionTrigger::Predictive, None);
        let foreign = CompactionScope { product_id: "other-product", ..old };
        for result in [
            test.worker.begin_compaction(foreign, &operation, guard()).await,
            test.peer.confirm_compaction_started(foreign, &operation).await.map(|_| ()),
        ] {
            assert!(matches!(result, Err(StoreError::LeaseDenied)), "{result:?}");
        }
        query("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
               VALUES (?, ?, ?, 0)")
            .bind(foreign.product_id).bind(&test.session).bind(AGENT)
            .execute(&mut test.observer).await.unwrap();
        let cancelled = RunWriteGuard::new(|| Err(StoreError::WriteCancelled));
        assert!(matches!(
            test.worker
                .begin_compaction(old, &operation, cancelled)
                .await,
            Err(StoreError::WriteCancelled)
        ));
        assert!(
            !test
                .peer
                .confirm_compaction_started(old, &operation)
                .await
                .unwrap()
        );
        test.worker
            .begin_compaction(old, &operation, guard())
            .await
            .unwrap();
        test.observer
            .execute("UPDATE lease SET expires_at = 0")
            .await
            .unwrap();
        assert!(matches!(
            test.worker
                .confirm_compaction_started(old, &operation)
                .await,
            Err(StoreError::LeaseDenied)
        ));
        let token = test
            .peer
            .acquire_lease(&test.session, AGENT, "second-worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let new = CompactionScope {
            lease: &token,
            ..old
        };
        let result = failed();
        assert!(matches!(
            test.worker
                .commit_compaction(old, &operation, &result, guard())
                .await,
            Err(StoreError::LeaseDenied)
        ));
        assert!(
            !test
                .peer
                .confirm_compaction_started(new, &operation)
                .await
                .unwrap()
        );
        test.peer
            .begin_compaction(new, &operation, guard())
            .await
            .unwrap();
        let outcome = test
            .peer
            .commit_compaction(new, &operation, &result, guard())
            .await
            .unwrap();
        assert!(outcome.projection.is_none());
        let snapshot = test
            .worker
            .read_run_snapshot(&test.session, AGENT, RUN, &token)
            .await
            .unwrap();
        assert_eq!(snapshot.context, test.opened.context);
        assert_eq!(
            snapshot.context_coordinates,
            test.opened.context_coordinates
        );
        assert_eq!(
            test.worker
                .confirm_compaction(old, &operation, &result)
                .await
                .unwrap(),
            Some(outcome.version)
        );
    })
    .await;
}

#[tokio::test]
async fn mysql_reads_the_current_compaction_request_after_lease_takeover() {
    with_mysql(|mut fixture| async move {
        let instruction = "Keep the exact\ninstruction.";
        fixture.peer.submit_pending_compaction(
            input(&fixture.session, "manual", &fixture.config),
            PendingCompactionConfig::Inherited,
            Some(instruction),
        ).await.unwrap();
        let intake = fixture.worker.intake_step(&fixture.session, AGENT, RUN, &fixture.token).await.unwrap();
        let intent = intake.intent_through.unwrap();
        let original = scope(&fixture.session, &fixture.token, intake.version, 0);
        let explicit = CompactionInput::Explicit {
            request_id: "manual".into(),
            instruction: Some(instruction.into()),
        };
        assert_eq!(fixture.worker.read_compaction_input(original, intent).await.unwrap(), explicit);
        let input_seq = i64::try_from(intent).unwrap();
        let (original_content, original_digest): (String, String) = sqlx_core::query_as::query_as(
            "SELECT content, content_digest FROM journal
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        )
        .bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT).bind(input_seq)
        .fetch_one(&mut fixture.observer).await.unwrap();
        let content = json!({"request_id":"other","input":{"kind":"compact","instruction":"other"}}).to_string();
        assert_eq!(query("UPDATE journal SET content = ?, content_digest = lower(left(sha2(?, 256), 16))
                         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?")
            .bind(&content).bind(&content).bind(PRODUCT.product_id).bind(&fixture.session).bind(AGENT)
            .bind(input_seq).execute(&mut fixture.observer).await.unwrap().rows_affected(), 1);
        assert_eq!(fixture.worker.read_compaction_input(original, intent).await.unwrap(), explicit);

        assert!(matches!(fixture.worker.read_compaction_input(original, intent - 1).await, Err(StoreError::RequestConflict)));
        for invalid in [CompactionScope { run_id: "other-run", ..original }, CompactionScope { step: 1, ..original }] {
            assert!(matches!(fixture.worker.read_compaction_input(invalid, intent).await, Err(StoreError::RequestConflict)));
        }
        for invalid in [CompactionScope { product_id: "other-product", ..original },
                        CompactionScope { session_id: "other-session", ..original },
                        CompactionScope { agent_id: "other-agent", ..original }] {
            assert!(matches!(fixture.worker.read_compaction_input(invalid, intent).await, Err(StoreError::LeaseDenied)));
        }

        query("UPDATE lease SET expires_at = 0").execute(&mut fixture.observer).await.unwrap();
        let takeover = fixture.peer.acquire_lease(&fixture.session, AGENT, "takeover").await.unwrap().unwrap().token;
        assert!(matches!(fixture.worker.read_compaction_input(original, intent).await, Err(StoreError::LeaseDenied)));
        let resumed = CompactionScope { lease: &takeover, ..original };
        assert_eq!(fixture.peer.read_compaction_input(resumed, intent).await.unwrap(), explicit);

        let operation = operation(0, CompactionTrigger::Manual, Some(intent));
        fixture.peer.begin_compaction(resumed, &operation, guard()).await.unwrap();
        let result = CompactionResult::Failed {
            reason: "device unavailable".into(),
            model: None,
            usage: None,
        };
        let receipt = fixture.peer.commit_compaction(resumed, &operation, &result, guard()).await.unwrap();
        assert_eq!(
            fixture.worker.confirm_compaction(original, &operation, &result).await.unwrap(),
            Some(receipt.version),
        );
        let content: String = query_scalar(
            "SELECT content FROM journal
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?",
        )
        .bind(PRODUCT.product_id)
        .bind(&fixture.session)
        .bind(AGENT)
        .bind(i64::try_from(receipt.version.journal_seq).unwrap())
        .fetch_one(&mut fixture.observer).await.unwrap();
        let content: Value = serde_json::from_str(&content).unwrap();
        assert_eq!(content["request_id"], "manual");

        query("UPDATE journal SET content = ?, content_digest = ?
               WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?")
            .bind(original_content).bind(original_digest).bind(PRODUCT.product_id)
            .bind(&fixture.session).bind(AGENT).bind(input_seq)
            .execute(&mut fixture.observer).await.unwrap();
        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.peer.archive_current(ArchiveSession {
            target, retention_seconds: 120.0, close_active: true, holder: "archive",
        }, "archive-manual").await.unwrap();
        assert!(matches!(
            fixture.worker.confirm_compaction(original, &operation, &result).await,
            Err(StoreError::SessionArchived)
        ));
        let hot_receipts: i64 = query_scalar("SELECT COUNT(*) FROM compaction_receipt")
            .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(hot_receipts, 0);
        fixture.peer.restore_current(target, "restore-manual").await.unwrap();
        fixture.observer.execute("RENAME TABLE journal TO fixture_journal").await.unwrap();
        let confirmed = fixture.worker.confirm_compaction(original, &operation, &result).await;
        fixture.observer.execute("RENAME TABLE fixture_journal TO journal").await.unwrap();
        assert_eq!(confirmed.unwrap(), Some(receipt.version));
    }).await;
}

#[tokio::test]
async fn mysql_idle_manual_compaction_wakes_a_run_that_ends_without_a_step() {
    with_mysql(async |mut test| {
        let SessionAdmission::Created(session) = test.peer.create_session_current(
            NewSession {
                product: PRODUCT, request_id: "idle-compaction", main_agent_id: AGENT, metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("expected an idle session") };
        // A compaction request is an instruction that never enters the model
        // input (CP-11), so it has a single shape. It is this session's first
        // input, so it declares the complete configuration.
        let message = PreparedUserMessage { agent_id: "", config: &declaration(), ..input(&session, "manual-only", &test.config) };
        let (located, admission) = test.peer
            .submit_pending_compaction(message, PendingCompactionConfig::Config, None)
            .await
            .unwrap();
        assert_eq!(located, AGENT, "the main agent is located inside the write");
        assert_eq!(admission.wake.unwrap().session_id, session);
        let lease = test.worker.acquire_lease(&session, AGENT, "worker").await.unwrap().unwrap().token;
        let opened = test.worker.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap().snapshot;
        assert_eq!(opened.compaction.purpose, RunPurpose::CompactionOnly);
        assert_eq!(opened.step, 0);
        assert!(opened.context.is_empty());
        let reloaded = test.worker.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap();
        assert_eq!(reloaded.compaction, opened.compaction);
        assert_eq!(reloaded.version, opened.version);
        assert!(reloaded.elapsed_wall_seconds >= opened.elapsed_wall_seconds);
        let operation = operation(0, CompactionTrigger::Manual, opened.compaction.intent_through);
        let scope = scope(&session, &lease, opened.version, 0);
        test.worker.begin_compaction(scope, &operation, guard()).await.unwrap();
        let done = test.worker.commit_compaction(scope, &operation, &failed(), guard()).await.unwrap();
        assert_eq!(done.state.intent_through, None);
        let terminal = [RunCommitRow {
            kind: RunRowKind::RunEnded,
            source_key: "terminal".into(),
            content: json!({"outcome": "completed", "stop_reason": {"kind": "compaction_done", "text": "fixture"}})
                .as_object().unwrap().clone(),
        }];
        let outcome = test.worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease, expected: done.version, rows: &terminal,
        }).await.unwrap();
        assert!(matches!(outcome, RunCommitOutcome::Committed { .. }));
        let facts: Vec<String> = query_scalar("SELECT type COLLATE utf8mb4_0900_ai_ci FROM journal
             WHERE session_id = ? ORDER BY seq")
            .bind(&session).fetch_all(&mut test.observer).await.unwrap();
        assert_eq!(facts, ["session.created", "run.started", "input.received", "context.compaction", "run.ended"]);
        let leases: i64 = query_scalar("SELECT COUNT(*) FROM lease WHERE session_id = ?")
            .bind(&session).fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(leases, 0);
    }).await;
}

/// The compaction fact takes its number from the session's main-row head, and
/// the subject's `folded_through`+`rev` compare-and-set still refuses a stale
/// subject after the sequence moved on.
#[tokio::test]
async fn mysql_compaction_numbers_from_the_session_head_and_keeps_its_cas() {
    with_mysql(async |mut test| {
        let session = test.session.clone();
        let lease = test.token.clone();
        let scope = scope(&session, &lease, test.opened.version, 0);
        let operation = operation(0, CompactionTrigger::Predictive, None);
        test.worker.begin_compaction(scope, &operation, guard()).await.unwrap();
        let cut = test.opened.context_coordinates[1];
        let result = CompactionResult::Completed {
            name: "Fixture compaction".into(),
            description: None,
            cut, summary: "fixture summary".into(), model: None, usage: None,
            archive: CompactionArchive { device_id: "fixture-device".into(), path: "/fixture/.anywhere/compaction/history.md".into() },
            message: json!({"role": "system-reminder", "kind": "context_compacted", "title": "上下文已压缩",
                "content": "fixture reminder", "timestamp": 0, "metadata": {}}),
        };
        let head_before: i64 = query_scalar(&format!(
            "SELECT journal_head FROM view_agent WHERE session_id = '{session}' AND parent_agent_id IS NULL"
        )).fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(head_before, i64::try_from(scope.expected.journal_seq).unwrap(), "a single subject: head equals its bound");

        let committed = test.worker.commit_compaction(scope, &operation, &result, guard()).await.unwrap();
        let head_after: i64 = query_scalar(&format!(
            "SELECT journal_head FROM view_agent WHERE session_id = '{session}' AND parent_agent_id IS NULL"
        )).fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(head_after, head_before + 1, "the compaction fact advanced the session head by one");
        assert_eq!(committed.version.journal_seq, scope.expected.journal_seq + 1);
        let max_seq: i64 = query_scalar(&format!("SELECT MAX(seq) FROM journal WHERE session_id = '{session}'"))
            .fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(head_after, max_seq, "the head is the session's last fact");

        // The subject's own bound moved with the fact; a stale scope is still refused.
        let stale = CompactionScope { expected: scope.expected, ..scope };
        assert!(matches!(
            test.worker.commit_compaction(stale, &operation, &result, guard()).await,
            Err(StoreError::RequestConflict) | Err(StoreError::InconsistentState)
        ));
        let head_stale: i64 = query_scalar(&format!(
            "SELECT journal_head FROM view_agent WHERE session_id = '{session}' AND parent_agent_id IS NULL"
        )).fetch_one(&mut test.observer).await.unwrap();
        assert_eq!(head_stale, head_after, "a refused stale compaction takes no number");
    }).await;
}
