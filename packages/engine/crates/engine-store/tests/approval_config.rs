#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{num::NonZeroU16, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ApprovalAnswer, ApprovalConfigScope, ApprovalReviewer, ApprovedAction,
        BlockResolution, BlockRun, BlockStart, BlockTarget, BlockingStore, CreateSessionWithBackground,
        CreationBackground, LeaseStore, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource,
        RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
        ScheduledAdmissionStore, SessionAdmission, StoreError, SuspendOutcome,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};

#[cfg(feature = "database-contract-tests")]
use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
#[cfg(feature = "database-contract-tests")]
use sqlx_core::{connection::Connection as _, query::query, query_scalar::query_scalar};
#[cfg(feature = "database-contract-tests")]
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
#[cfg(feature = "database-contract-tests")]
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "approval-history",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "approval-history-run";
const CALL: &str = "frozen-read";
const SEED: &str = "INSERT INTO products (id, name, public_key_pem, created_at)
    VALUES ('approval-history', 'fixture', 'fixture', '2026-01-01T00:00:00Z')";

#[allow(clippy::large_enum_variant)]
enum Inspect {
    Sqlite(PathBuf),
    #[cfg(feature = "database-contract-tests")]
    Postgres(PgConnection),
    #[cfg(feature = "database-contract-tests")]
    Mysql(MySqlConnection),
}

enum Mutation<'a> {
    Rebind { session: &'a str, config: String },
    ProductGeneration(i64),
    Corrupt { session: &'a str, seq: i64 },
    CorruptSnapshot { session: &'a str, seq: i64 },
}

impl Inspect {
    async fn change(&mut self, mutation: Mutation<'_>) {
        let changed = match (self, mutation) {
            (Self::Sqlite(path), Mutation::Rebind { session, config }) => Connection::open(path)
                .unwrap().execute("UPDATE view_agent SET config = ?1 WHERE session_id = ?2 AND agent_id = ?3",
                    params![config, session, AGENT]).unwrap() as u64,
            (Self::Sqlite(path), Mutation::ProductGeneration(generation)) => Connection::open(path)
                .unwrap().execute("UPDATE products SET product_auth_version = ?1 WHERE id = ?2",
                    params![generation, PRODUCT.product_id]).unwrap() as u64,
            (Self::Sqlite(path), Mutation::Corrupt { session, seq }) => Connection::open(path)
                .unwrap().execute("UPDATE journal SET content_digest = 'corrupt' WHERE session_id = ?1 AND agent_id = ?2 AND seq = ?3",
                    params![session, AGENT, seq]).unwrap() as u64,
            (Self::Sqlite(path), Mutation::CorruptSnapshot { session, seq }) => Connection::open(path)
                .unwrap().execute("UPDATE view_run_step SET approval_config_digest = 'corrupt' WHERE session_id = ?1 AND agent_id = ?2 AND seq = ?3",
                    params![session, AGENT, seq]).unwrap() as u64,
            #[cfg(feature = "database-contract-tests")]
            (Self::Postgres(conn), Mutation::Rebind { session, config }) => query(
                "UPDATE view_agent SET config = $1 WHERE session_id = $2 AND agent_id = $3",
            ).bind(config).bind(session).bind(AGENT).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Postgres(conn), Mutation::ProductGeneration(generation)) => query(
                "UPDATE products SET product_auth_version = $1 WHERE id = $2",
            ).bind(generation).bind(PRODUCT.product_id).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Postgres(conn), Mutation::Corrupt { session, seq }) => query(
                "UPDATE journal SET content_digest = 'corrupt' WHERE session_id = $1 AND agent_id = $2 AND seq = $3",
            ).bind(session).bind(AGENT).bind(seq).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Postgres(conn), Mutation::CorruptSnapshot { session, seq }) => query(
                "UPDATE view_run_step SET approval_config_digest = 'corrupt' WHERE session_id = $1 AND agent_id = $2 AND seq = $3",
            ).bind(session).bind(AGENT).bind(seq).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Mysql(conn), Mutation::Rebind { session, config }) => query(
                "UPDATE view_agent SET config = ? WHERE session_id = ? AND agent_id = ?",
            ).bind(config).bind(session).bind(AGENT).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Mysql(conn), Mutation::ProductGeneration(generation)) => query(
                "UPDATE products SET product_auth_version = ? WHERE id = ?",
            ).bind(generation).bind(PRODUCT.product_id).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Mysql(conn), Mutation::Corrupt { session, seq }) => query(
                "UPDATE journal SET content_digest = 'corrupt' WHERE session_id = ? AND agent_id = ? AND seq = ?",
            ).bind(session).bind(AGENT).bind(seq).execute(conn).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            (Self::Mysql(conn), Mutation::CorruptSnapshot { session, seq }) => query(
                "UPDATE view_run_step SET approval_config_digest = 'corrupt' WHERE session_id = ? AND agent_id = ? AND seq = ?",
            ).bind(session).bind(AGENT).bind(seq).execute(conn).await.unwrap().rows_affected(),
        };
        assert_eq!(changed, 1);
    }
}

fn draft(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    let Value::Object(content) = content else { panic!("fact must be an object") };
    RunCommitRow { kind, source_key: key.into(), content }
}

fn config(binding: &str) -> Map<String, Value> {
    Map::from_iter([("devices".into(), json!({
        "list": [{
            "id": "device-1", "type": "local", "root": "/fixture/root", "binding_id": binding,
        }],
    }))])
}

async fn approval_config_contract<S>(worker: S, peer: S, mut inspect: Inspect)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + BlockingStore + LeaseStore + RunCommitStore
        + RunIntakeStore,
{
    check_approval_recovery(&worker, &peer, &mut inspect).await;
}

/// A complete next-generation declaration: the Device binding this contract is
/// about, plus the catalogue and agent the resolver derives the Runtime view from.
fn declaration(binding: &str) -> Map<String, Value> {
    let mut fields = config(binding);
    fields.insert("agent".into(), json!({
        "name": AGENT, "model_policy": {"model_id": "fixture-model"}, "tools": ["Read", "Skill"],
        "skills": [{
            "name": "fixture-skill", "description": "Fixture skill",
            "device": "device-1", "path": "/fixture/skill/SKILL.md",
        }],
    }));
    fields.insert("models".into(), json!([{
        "id": "fixture-model", "name": "fixture", "provider": "openai-responses",
        "base_url": "http://127.0.0.1:9/v1",
    }]));
    fields.insert("permission".into(), json!({"preset": "workspace_default"}));
    fields
}

async fn check_approval_recovery<S>(worker: &S, peer: &S, inspect: &mut Inspect)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + BlockingStore + LeaseStore + RunCommitStore
        + RunIntakeStore,
{
    let SessionAdmission::Created(session) = worker.create_session_current(NewSession {
        product: PRODUCT,
        request_id: "create",
        main_agent_id: AGENT,
        metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("new fixture session") };
    let frozen = declaration("original-device");
    for (request_id, input) in [("base", declaration("base-device")), ("approval-input", frozen.clone())] {
        let message = PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id,
            body: request_id, title: None, config: &input, metadata: None,
        };
        let (agent, _) = worker.submit_pending_message(message).await.unwrap();
        assert_eq!(agent, AGENT);
    }
    let old = worker.acquire_lease(&session, AGENT, "original-node").await.unwrap().unwrap().token;
    let opened = worker.open_run(&session, AGENT, RUN, &old).await.unwrap().unwrap();
    let original_seq = opened.snapshot.config_seq;
    assert_eq!(opened.snapshot.config["model"]["id"], "fixture-model");
    assert_eq!(opened.snapshot.config["skills"], frozen["agent"]["skills"]);
    assert_eq!(opened.snapshot.config["tools"], frozen["agent"]["tools"]);
    let frozen = opened.snapshot.config;
    let action = ApprovedAction {
        name: "Read".into(), title: "Read the approved file".into(),
        arguments: Map::from_iter([("path".into(), json!("notes"))]),
        resolved_paths: None, bash_execution: None, device_directories: None, mcp_execution: None,
        resolved_file: Some(Map::from_iter([("device_id".into(), json!("device-1"))])),
    };
    let approval = BlockStart::Approval {
        action: action.clone(), reason: Map::new(), reviewer: ApprovalReviewer::User,
        deadline: worker.block_clock().await.unwrap() + 120.0,
    };
    let block_id = approval.id(RUN, CALL);
    let RunCommitOutcome::Committed { version: RunVersion { journal_seq: started, .. }, .. } = worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &old,
        expected: opened.snapshot.version,
        rows: &[
            draft(RunRowKind::StepStarted, "open-step", json!({})),
            draft(RunRowKind::ModelCall, "model-reply", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "tool_calls":[{"id":CALL,"name":"Read"}]},
            })),
            approval.row(&block_id, CALL).unwrap(),
        ],
    }).await.unwrap() else { panic!("expected an approval start") };
    let claim = |lease| BlockRun { session_id: &session, agent_id: AGENT, run_id: RUN, lease };
    assert_eq!(worker.suspend_run(claim(&old)).await.unwrap(), SuspendOutcome::Parked);
    let target = BlockTarget { product: PRODUCT, session_id: &session, agent_id: AGENT, block_id: &block_id };
    assert!(matches!(peer.approve(target, ApprovalAnswer::Approved).await.unwrap(), BlockResolution::Resolved { wake: true, .. }));
    let replacement = config("different-physical-device");
    inspect.change(Mutation::Rebind { session: &session, config: Value::Object(replacement.clone()).to_string() }).await;

    let stale_scope = ApprovalConfigScope {
        run: claim(&old),
        block_id: &block_id, call_id: CALL, started_seq: started, format_version: 3, action: &action,
    };
    assert!(matches!(worker.approval_config(stale_scope).await, Err(StoreError::LeaseDenied)));
    let current = peer.acquire_lease(&session, AGENT, "next-node").await.unwrap().unwrap().token;
    let scope = ApprovalConfigScope { run: BlockRun { lease: &current, ..stale_scope.run }, ..stale_scope };
    let resumed = peer.open_run(&session, AGENT, "unused-run", &current).await.unwrap().unwrap();
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert_eq!(resumed.snapshot.config, replacement);
    let authorized = peer.approval_config(scope).await.unwrap();
    assert_eq!(authorized.source_seq.get(), original_seq);
    assert_eq!(authorized.value, frozen);
    assert_eq!(authorized.provenance.product_id, PRODUCT.product_id);
    assert_eq!(authorized.provenance.product_auth_version, 1);
    inspect.change(Mutation::Corrupt { session: &session, seq: i64::try_from(started).unwrap() }).await;
    let from_checkpoint = peer.approval_config(scope).await.unwrap();
    assert_eq!(from_checkpoint.value, frozen);
    assert_eq!(from_checkpoint.provenance, authorized.provenance);

    let mut different_action = action.clone();
    different_action.arguments.insert("path".into(), json!("a different file"));
    assert!(matches!(peer.approval_config(ApprovalConfigScope { action: &different_action, ..scope }).await,
        Err(StoreError::InconsistentState)));
    inspect.change(Mutation::ProductGeneration(2)).await;
    assert!(matches!(peer.approval_config(scope).await, Err(StoreError::UnverifiedProduct)));
    inspect.change(Mutation::ProductGeneration(1)).await;
    inspect.change(Mutation::Corrupt { session: &session, seq: i64::try_from(original_seq).unwrap() }).await;
    assert_eq!(peer.approval_config(scope).await.unwrap().value, frozen);
    inspect.change(Mutation::CorruptSnapshot { session: &session, seq: i64::try_from(started).unwrap() }).await;
    assert!(matches!(peer.approval_config(scope).await, Err(StoreError::InconsistentState)));
}

// @proves D-06 T-23 L-04
#[tokio::test]
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
async fn sqlite_reads_the_verified_config_before_approval() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("approval-config.db");
    let worker = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    Connection::open(&path).unwrap().execute(SEED, []).unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    approval_config_contract(worker, peer, Inspect::Sqlite(path)).await;
}

#[cfg(feature = "database-contract-tests")]
#[tokio::test]
async fn postgres_reads_the_verified_config_before_approval() {
    use std::{num::NonZeroU32, time::Duration};
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("isolated contract tests require ANYWHERE_TEST_POSTGRES_URL").parse().unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin).await.unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("contract_approval_{suffix}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let outcome = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget).await.unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget).await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query(SEED).execute(&mut inspect).await.unwrap();
        approval_config_contract(worker, peer, Inspect::Postgres(inspect)).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    outcome.unwrap();
}

#[cfg(feature = "database-contract-tests")]
#[tokio::test]
async fn mysql_reads_the_verified_config_before_approval() {
    use std::{num::NonZeroU32, time::Duration};
    let options: MySqlConnectOptions = std::env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated contract tests require ANYWHERE_TEST_MYSQL_URL").parse().unwrap();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12)) COLLATE utf8mb4_0900_ai_ci")
        .fetch_one(&mut admin).await.unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_approval_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
    let scoped = options.database(&database);
    let outcome = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let worker = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, budget).await.unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, budget).await.unwrap();
        let mut inspect = MySqlConnection::connect_with(&scoped).await.unwrap();
        query(SEED).execute(&mut inspect).await.unwrap();
        approval_config_contract(worker, peer, Inspect::Mysql(inspect)).await;
    }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
    outcome.unwrap();
}
