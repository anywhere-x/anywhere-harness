//! The same independent reviewer Store contract runs against all three providers.

#[cfg(feature = "database-contract-tests")]
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ApprovalAnswer, ApprovalConfigScope, ApprovalReviewer, ApprovedAction,
        ArchiveSession, ArchiveStore, ArchiveTarget,
        BlockInvalidArgument, BlockResolution, BlockRun, BlockStart, BlockTarget, BlockingStore,
        CreateSessionWithBackground, CreationBackground, LeaseStore, MessageAdmission, NewSession,
        PendingCompactionConfig, PreparedUserMessage, ProductSource, ProductStore, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, SessionAdmission,
        ScheduledAdmissionStore, StopAgent, StopOutcome, StopStore, SuspendOutcome,
        ai_review::{AiReviewConclusion, AiReviewDecision, AiReviewRisk,
            AiReviewStatus, AiReviewStore, AiReviewTarget, AiReviewUsage},
    },
};
use serde_json::{Map, Value, json};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "contract-reviewer", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "review-run";
const CALL: &str = "review-call";
const FIXTURE_KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";

/// The configuration every input in this contract carries: the reviewer under
/// `permission`, plus the catalogue and agent the resolver requires.
fn review_config() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "review-catalogue-id", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "review agent",
            "model_policy": {"model_id": "review-catalogue-id"}, "tools": ["Read"],
        },
        "permission": {
            "attitude": "ai_review",
            "reviewer": {"model": {"id": "review-catalogue-id", "name": "fixture-model"}, "timeout_s": 60},
        },
    })
    .as_object()
    .unwrap()
    .clone()
}

fn row(kind: RunRowKind, key: &str, value: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: value.as_object().unwrap().clone() }
}

// @scenario ai-review-own-run-requests@dc9be5d2c84db367
async fn contract<S>(worker: &S, peer: &S, sqlite_path: Option<&std::path::Path>)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + AiReviewStore + ArchiveStore + BlockingStore
        + LeaseStore + ProductStore + RunCommitStore + RunIntakeStore + StopStore,
{
    worker.product_put(PRODUCT.product_id, "Synthetic reviewer", FIXTURE_KEY).await.unwrap();
    let SessionAdmission::Created(session) = worker.create_session_current(NewSession {
        product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("isolated session"); };
    // The review configuration: `permission` names the independent reviewer and
    // is kept as declared. The catalogue and agent are what the resolver needs
    // to accept the input; `agent_label` is the agent's own label.
    let config = review_config();
    let prior_request = format!("{}Keep this final detail.", "original request text\n".repeat(300));
    for (previous_run, body) in [
        ("z-oldest", "outside the review window"),
        ("b-outside", "also outside the review window"),
        ("a-older", "older request"),
        ("m-prior", prior_request.as_str()),
    ] {
        let (_, scheduled) = worker.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: previous_run,
            body, title: None, config: &config, metadata: None,
        }).await.unwrap();
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "each fixture input is a new delivery, got {:?}", scheduled.admission);
        let lease = worker.acquire_lease(&session, AGENT, previous_run).await.unwrap().unwrap().token;
        let opened = worker.open_run(&session, AGENT, previous_run, &lease).await.unwrap().unwrap();
        assert!(matches!(worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT,
            run_id: previous_run, lease: &lease, expected: opened.snapshot.version,
            rows: &[row(RunRowKind::RunEnded, &format!("end:{previous_run}"), json!({
                "outcome": "completed",
                "stop_reason": {"kind": "model_completed", "text": "fixture"},
            }))],
        }).await.unwrap(), RunCommitOutcome::Committed { .. }));
    }
    worker.submit_pending_compaction(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: AGENT, request_id: "compact-only",
        body: "", title: None, config: &config, metadata: None,
    }, PendingCompactionConfig::Inherited, Some("Summarize the fixture history")).await.unwrap();
    let lease = worker.acquire_lease(&session, AGENT, "compact-worker").await.unwrap().unwrap().token;
    let opened = worker.open_run(&session, AGENT, "compact-run", &lease).await.unwrap().unwrap();
    assert_eq!(opened.snapshot.step, 0);
    assert!(matches!(worker.stop_agent(StopAgent {
        product: PRODUCT, session_id: &session, agent_id: AGENT, holder: "stop-compact",
    }).await.unwrap(), StopOutcome::Accepted { run_id, .. } if run_id == "compact-run"));
    let archive_target = ArchiveTarget { product: PRODUCT, session_id: &session };
    worker.archive_current(ArchiveSession {
        target: archive_target, retention_seconds: 120.0, close_active: false, holder: "archive-worker",
    }, "archive-review").await.unwrap();
    peer.restore_current(archive_target, "restore-review").await.unwrap();
    for (request_id, body) in [("request", "first request"), ("followup", "follow-up request")] {
        let (_, scheduled) = worker.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id, body,
            title: None, config: &config, metadata: None,
        }).await.unwrap();
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "each fixture input is a new delivery, got {:?}", scheduled.admission);
    }
    let lease = worker.acquire_lease(&session, AGENT, "initial").await.unwrap().unwrap().token;
    let opened = worker.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
    let model = worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease,
        expected: opened.snapshot.version,
        rows: &[
            row(RunRowKind::StepStarted, "open", json!({})),
            row(RunRowKind::ModelCall, "model", json!({"outcome":"completed","attempts":1,"retries":[],
                "message":{"role":"assistant","tool_calls":[{"id":CALL,"name":"Read"}]}})),
        ],
    }).await.unwrap();
    let RunCommitOutcome::Committed { version, .. } = model else { panic!("model reply"); };
    let action = ApprovedAction {
        name:"Read".into(), title:"Read File".into(), arguments: Map::from_iter([("path".into(), json!("approved"))]),
        resolved_paths: None, resolved_file: None, bash_execution: None, device_directories: None, mcp_execution: None,
    };
    let start = BlockStart::Approval {
        action: action.clone(),
        reason: Map::from_iter([
            ("verdict".into(), json!("ask")), ("reason".into(), json!("fixture rule")), ("in_sandbox".into(), json!(false)),
        ]),
        reviewer: ApprovalReviewer::Ai, deadline: worker.block_clock().await.unwrap() + 60.0,
    };
    let block_id = start.id(RUN, CALL);
    let accepted = worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease, expected: version,
        rows: &[start.row(&block_id, CALL).unwrap()],
    }).await.unwrap();
    let RunCommitOutcome::Committed { version, .. } = accepted else { panic!("committed approval"); };
    let target = AiReviewTarget {
        product_id: PRODUCT.product_id.into(),
        session_id: session.clone(), agent_id: AGENT.into(), run_id: RUN.into(),
        block_id: block_id.clone(), call_id: CALL.into(), started_seq: version.journal_seq,
    };
    let wrong = AiReviewTarget { started_seq: target.started_seq - 1, ..target.clone() };
    let sqlite = sqlite_path.map(|path| rusqlite::Connection::open(path).unwrap());
    if let Some(db) = &sqlite {
        db.execute("ALTER TABLE journal RENAME TO fixture_journal", []).unwrap();
    }
    assert!(peer.read_ai_review(&wrong).await.unwrap().is_none());
    let review = peer.read_ai_review(&target).await.unwrap().unwrap();
    if let Some(db) = &sqlite {
        db.execute("ALTER TABLE fixture_journal RENAME TO journal", []).unwrap();
    }
    assert_eq!(review.user_messages, [
        prior_request.as_str(), "first request", "follow-up request",
    ]);
    assert_eq!(review.agent_label, "review agent");
    assert_eq!(review.arguments, action.arguments);
    assert_eq!(review.reviewer.unwrap()["model"]["id"], "review-catalogue-id");
    let source = review.provenance;
    assert!(matches!(peer.ai_review_status(&target, &source).await.unwrap(), AiReviewStatus::Pending(_)));
    let mut wrong_source = source.clone();
    wrong_source.product_key_version += 1;
    assert_eq!(peer.ai_review_status(&target, &wrong_source).await.unwrap(), AiReviewStatus::Revoked);
    let run = BlockRun { session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease };
    assert_eq!(worker.suspend_run(run).await.unwrap(), SuspendOutcome::Parked);
    assert_eq!(peer.approve(BlockTarget {
        product: PRODUCT, session_id: &session, agent_id: AGENT, block_id: &block_id,
    }, ApprovalAnswer::Approved).await.unwrap(), BlockResolution::InvalidArgument(BlockInvalidArgument::AiApproval));
    let verdict = || AiReviewConclusion::Verdict {
        provenance: source.clone(), decision: AiReviewDecision::Allow, risk: AiReviewRisk::Low,
        reason: "Synthetic request justifies this file".into(), model: "fixture-model".into(),
        usage: AiReviewUsage::default(),
    };
    assert!(matches!(peer.finish_ai_review(&target, verdict()).await.unwrap(), BlockResolution::Resolved { wake: true, .. }));
    assert_eq!(worker.ai_review_status(&target, &source).await.unwrap(), AiReviewStatus::Closed);
    assert!(matches!(worker.finish_ai_review(&target, verdict()).await.unwrap(), BlockResolution::NotFound | BlockResolution::AlreadyResolved));
    let lease = peer.acquire_lease(&session, AGENT, "resume").await.unwrap().unwrap().token;
    let scope = ApprovalConfigScope {
        run: BlockRun { lease: &lease, ..run }, block_id: &block_id, call_id: CALL,
        started_seq: target.started_seq, format_version: 3, action: &action,
    };
    assert_eq!(peer.approval_config(scope).await.unwrap().provenance, source);
}

/// The review anchor must read the reviewable decision from an `Ask` basis whether the producer wrote
/// `verdict` (every current producer) or only `decision` (sandbox-escape approvals written before the key
/// was added). Without the fallback a still-pending legacy approval is rejected as unverifiable history
/// ("无法验证原审批历史") and times out instead of being reviewed.
///
/// Runs under its own product registration in a fresh database (a product's public key is unique), so the
/// only state it shares with `contract` is the fixture identity itself.
// @proves RV-03 RV-06
async fn decision_only_basis_is_reviewable<S>(worker: &S, peer: &S)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + AiReviewStore + BlockingStore + LeaseStore
        + ProductStore + RunCommitStore + RunIntakeStore,
{
    worker.product_put(PRODUCT.product_id, "Synthetic reviewer", FIXTURE_KEY).await.unwrap();
    for (case, basis) in [
        ("verdict", Map::from_iter([
            ("verdict".into(), json!("ask")), ("reason".into(), json!("rule")), ("in_sandbox".into(), json!(false))])),
        ("decision-only-legacy-escape", Map::from_iter([
            ("source".into(), json!("command")), ("code".into(), json!("sandbox_escape")),
            ("decision".into(), json!("ask")), ("reason".into(), json!("requesting to run outside the sandbox")),
            ("in_sandbox".into(), json!(false)), ("escalated".into(), json!(true)),
        ])),
        ("both-keys-current-escape", Map::from_iter([
            ("code".into(), json!("sandbox_escape")), ("decision".into(), json!("ask")), ("verdict".into(), json!("ask")),
            ("reason".into(), json!("escape")), ("in_sandbox".into(), json!(false)),
        ])),
    ] {
        let product = PRODUCT;
        let SessionAdmission::Created(session) = worker.create_session_current(NewSession {
            product, request_id: &format!("create-{case}"), main_agent_id: AGENT, metadata: None,
        }, CreationBackground::default()).await.unwrap() else { panic!("isolated session for `{case}`"); };
        let (_, scheduled) = worker.submit_pending_message(PreparedUserMessage {
            product, session_id: &session, agent_id: "", request_id: "request", body: "run the escalated command",
            title: None, config: &review_config(),
            metadata: None,
        }).await.unwrap();
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "each fixture input is a new delivery, got {:?}", scheduled.admission);
        let lease = worker.acquire_lease(&session, AGENT, "initial").await.unwrap().unwrap().token;
        let opened = worker.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let model = worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease, expected: opened.snapshot.version,
            rows: &[row(RunRowKind::StepStarted, "open", json!({})),
                row(RunRowKind::ModelCall, "model", json!({"outcome":"completed","attempts":1,"retries":[],
                    "message":{"role":"assistant","tool_calls":[{"id":CALL,"name":"Bash"}]}}))],
        }).await.unwrap();
        let RunCommitOutcome::Committed { version, .. } = model else { panic!("model reply"); };
        let start = BlockStart::Approval {
            action: ApprovedAction {
                name: "Bash".into(), title: "Run Command".into(),
                arguments: Map::from_iter([("command".into(), json!("printf escape"))]),
                resolved_paths: None, resolved_file: None, bash_execution: None, device_directories: None, mcp_execution: None,
            },
            reason: basis, reviewer: ApprovalReviewer::Ai, deadline: worker.block_clock().await.unwrap() + 60.0,
        };
        let block_id = start.id(RUN, CALL);
        let accepted = worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease, expected: version,
            rows: &[start.row(&block_id, CALL).unwrap()],
        }).await.unwrap();
        let RunCommitOutcome::Committed { version, .. } = accepted else { panic!("committed approval"); };
        let target = AiReviewTarget {
        product_id: PRODUCT.product_id.into(),
            session_id: session.clone(), agent_id: AGENT.into(), run_id: RUN.into(),
            block_id, call_id: CALL.into(), started_seq: version.journal_seq,
        };
        let review = peer.read_ai_review(&target).await
            .unwrap_or_else(|error| panic!("basis `{case}` must be reviewable, got {error:?}"))
            .unwrap_or_else(|| panic!("basis `{case}` must resolve to a review input"));
        assert_eq!(review.verdict, "ask", "{case}");
        assert_eq!(review.tool_name, "Bash", "{case}");
        assert!(!review.in_sandbox, "{case}");
    }
}

// @scenario ai-review-external-writeback@a09fa025e346287e
// @proves RV-03 RV-05 RV-06
#[tokio::test]
// @scenario approval-deny-timeout@39e2ef20c4462573
async fn sqlite_review_contract() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("review.db");
    let worker = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    contract(&worker, &peer, Some(&path)).await;
}

/// Same store contract, isolated in its own database: `contract` leaves a parked run and a consumed
/// `create` request under its product, and creation/replay keys are scoped per product.
#[tokio::test]
async fn sqlite_review_reads_the_decision_from_every_ask_basis_shape() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("review-basis.db");
    let worker = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    decision_only_basis_is_reviewable(&worker, &peer).await;
}

#[cfg(feature = "database-contract-tests")]
mod databases {
    use std::{env, num::NonZeroU32, time::{Duration, SystemTime, UNIX_EPOCH}};

    use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
    use sqlx_core::{connection::Connection, query::query};
    use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
    use sqlx_postgres::{PgConnectOptions, PgConnection};

    use super::contract;

    fn namespace() -> String {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        format!("ai_review_{}_{nonce}", std::process::id())
    }

    #[tokio::test]
    async fn postgres_review_contract() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PG fixture").parse().unwrap();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let schema = namespace();

        let options = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
        let result = tokio::spawn(async move {
            let worker = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10)).await.unwrap();
            worker.initialize_schema().await.unwrap();
            let peer = PostgresProvider::connect(options, NonZeroU32::MIN, Duration::from_secs(10)).await.unwrap();
            contract(&worker, &peer, None).await;
        }).await;
    crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn mysql_review_contract() {
        let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL").expect("isolated MySQL fixture").parse().unwrap();
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        let database = namespace();
        query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
        let options = options.database(&database);
        let result = tokio::spawn(async move {
            let worker = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10)).await.unwrap();
            worker.initialize_schema().await.unwrap();
            let peer = MysqlProvider::connect(options, NonZeroU32::MIN, Duration::from_secs(10)).await.unwrap();
            contract(&worker, &peer, None).await;
        }).await;
        query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
        result.unwrap();
    }
}
