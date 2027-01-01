#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @proves BL-23 BL-27 BL-28

use std::{env, num::{NonZeroU32, NonZeroU64}, time::{Duration, SystemTime, UNIX_EPOCH}};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider},
    store::{ConfigProvenanceScope, ConfigProvenanceStore, LeaseStore, LeaseToken, StoreError,
        subagent_directory::{DirectoryWindow, SubagentDirectoryStore}},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{connection::Connection, executor::Executor, raw_sql::raw_sql};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const CALLER: ConfigProvenanceScope<'static> = ConfigProvenanceScope {
    session_id: "directory", agent_id: "c-primary", product_id: "owner", config_seq: NonZeroU64::MIN,
};
const BUDGET: Duration = Duration::from_secs(10);
const REVOKE_KEY: &str = "UPDATE products SET product_key_version=2 WHERE id='owner'";
const RESTORE_KEY: &str = "UPDATE products SET product_key_version=1 WHERE id='owner'";
const REVOKE_AUTH: &str = "UPDATE products SET product_auth_version=2 WHERE id='owner'";
const WORK_CARD: &str = "product_id='owner' AND session_id='directory' AND agent_id='c-10'
    AND entry_key='tool:tool-call'";

fn namespace() -> String {
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("list_subagents_{}_{nonce}", std::process::id())
}

#[tokio::test]
async fn postgres_directory_uses_a_scoped_snapshot_and_verifies_work() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL fixture").parse().unwrap();
    assert!(options.get_socket().is_none() && options.get_host() == "127.0.0.1");
    let mut setup = PgConnection::connect_with(&options).await.unwrap();
    let schema = namespace();

    let options = pg_statement_counts::isolate_database(&mut setup, &options, &schema).await;
    let test = tokio::spawn(async move {
        let mut db = PgConnection::connect_with(&options).await.unwrap();
        let store = PostgresProvider::connect(options, NonZeroU32::new(2).unwrap(), BUDGET).await.unwrap();
        store.initialize_schema().await.unwrap();
        db.execute(raw_sql(&fixture_sql())).await.unwrap();
        db.execute(raw_sql("UPDATE view_agent SET last_title=decode('7469746c6500e5ad97','hex')
            WHERE product_id='owner' AND agent_id='c-10'")).await.unwrap();
        let token = lease(&store).await;
        assert_directory(&store, &token, "title\0字").await;
        assert_resume_snapshot(&store, &token).await;
        db.execute(raw_sql(&replace_work(&tool_card(999)))).await.unwrap();
        assert_future_format(&store, &token).await;
        db.execute(raw_sql(&replace_work(&broken_work_digest()))).await.unwrap();
        assert_broken_digest(&store, &token).await;
        assert_lost_lease(&store, &token).await;
        let token = lease(&store).await;
        db.execute(raw_sql(REVOKE_KEY)).await.unwrap();
        assert_revoked(&store, &token).await;
        db.execute(raw_sql(RESTORE_KEY)).await.unwrap();
        db.execute(raw_sql(REVOKE_AUTH)).await.unwrap();
        assert_revoked(&store, &token).await;
    }).await;
    pg_statement_counts::drop_database(&mut setup, &schema, true).await;
    test.unwrap();
}

#[tokio::test]
async fn mysql_directory_uses_a_scoped_snapshot_and_verifies_work() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL").expect("isolated MySQL fixture").parse().unwrap();
    assert!(options.get_socket().is_none() && options.get_host() == "127.0.0.1");
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let name = namespace();
    setup.execute(raw_sql(&format!("CREATE DATABASE {name}"))).await.unwrap();
    let options = options.database(&name);
    let test = tokio::spawn(async move {
        let mut db = MySqlConnection::connect_with(&options).await.unwrap();
        let store = MysqlProvider::connect(options, NonZeroU32::new(2).unwrap(), BUDGET).await.unwrap();
        store.initialize_schema().await.unwrap();
        db.execute(raw_sql(&fixture_sql())).await.unwrap();
        let token = lease(&store).await;
        assert_directory(&store, &token, "last title").await;
        assert_resume_snapshot(&store, &token).await;
        db.execute(raw_sql(&replace_work(&tool_card(999)))).await.unwrap();
        assert_future_format(&store, &token).await;
        db.execute(raw_sql(&replace_work(&broken_work_digest()))).await.unwrap();
        assert_broken_digest(&store, &token).await;
        assert_lost_lease(&store, &token).await;
        let token = lease(&store).await;
        db.execute(raw_sql(REVOKE_KEY)).await.unwrap();
        assert_revoked(&store, &token).await;
        db.execute(raw_sql(RESTORE_KEY)).await.unwrap();
        db.execute(raw_sql(REVOKE_AUTH)).await.unwrap();
        assert_revoked(&store, &token).await;
    }).await;
    setup.execute(raw_sql(&format!("DROP DATABASE {name}"))).await.unwrap();
    test.unwrap();
}

fn fixture_sql() -> String {
    let mut agents = vec![
        "('directory','c-primary','owner',NULL,NULL,NULL,NULL,'created','idle',NULL,NULL,1,1,1,0)".into(),
        "('directory','c-other-product','other','c-primary','other','worker',NULL,'dispatched','idle',NULL,NULL,0,0,0,0)".into(),
        "('directory','c-10','other','c-primary','foreign-call','worker',NULL,'created','idle','run-1','foreign title',20,20,20,0)".into(),
        "('directory','c-associated','owner','c-00','other','worker',NULL,'dispatched','idle',NULL,NULL,0,0,0,0)".into(),
    ];
    for i in 0..9 {
        agents.push(format!("('directory','c-{i:02}','owner','c-primary','call-{i}','worker','task {i}','dispatched','idle',NULL,NULL,0,0,0,0)"));
    }
    agents.push("('directory','c-09','owner','c-primary','call-9','worker','task 9','created','running','run-9','running title',2,2,2,0)".into());
    agents.push("('directory','c-10','owner','c-primary','call-10','worker','fixture task','created','idle','run-1','last title',7,7,7,0)".into());
    let agents = agents.join(",");
    let ended = tool_card(1);
    let earlier = work_card("model:5", json!({
        "content": "stale", "occurred_at": 1230.0, "work_format_version": 1,
    }));
    let foreign = work_card("model:19", json!({
        "content": "foreign work", "occurred_at": 1240.0, "work_format_version": 1,
    }));
    format!(
        "INSERT INTO products (id,name,public_key_pem,created_at) VALUES
            ('owner','owner','fixture','2026-01-01'),('other','other','fixture','2026-01-01');
         INSERT INTO view_agent (session_id,agent_id,product_id,parent_agent_id,parent_call_id,definition_name,
            task_title,creation_state,status,run_id,last_title,folded_through,rev,agent_rev,inbox_rev) VALUES {agents};
         UPDATE view_agent SET config_seq=1,
            source_principal='{{\"product_id\":\"owner\",\"product_auth_version\":\"1\",\"product_key_version\":\"1\"}}'
            WHERE product_id='owner' AND session_id='directory' AND agent_id='c-primary';
         INSERT INTO view_timeline (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,rev,run_id,step,kind,payload) VALUES
            ('owner','directory','c-09',2,0,'run-9',2,2,'run-9',NULL,'run','{{}}'),
            ('owner','directory','c-10',1,0,'run-1',7,7,'run-1',NULL,'run',
                '{{\"stop_reason\":{{\"kind\":\"model_completed\",\"text\":\"owner reason\"}}}}'),
            ('owner','directory','c-10',2,1,'tool:tool-call',6,6,'run-1',1,'tool.ended','{ended}'),
            ('owner','directory','c-10',5,0,'model:5',5,5,'run-1',1,'model.call.content','{earlier}'),
            ('other','directory','c-10',1,0,'run-1',20,20,'run-1',NULL,'run',
                '{{\"stop_reason\":{{\"kind\":\"model_completed\",\"text\":\"foreign reason\"}}}}'),
            ('other','directory','c-10',19,0,'model:19',19,19,'run-1',1,'model.call.content','{foreign}');",
    )
}

fn work_card(key: &str, mut payload: Value) -> Value {
    let encoded = serde_json::to_vec(&("run-1", key, &payload)).unwrap();
    let digest = format!("{:x}", Sha256::digest(encoded));
    payload["result_digest"] = json!(&digest[..16]);
    payload
}

fn tool_card(version: i64) -> Value {
    work_card("tool:tool-call", json!({
        "name": "Read", "call_id": "tool-call", "arguments": {"path": "private"},
        "outcome": "completed", "result_seq": 6, "occurred_at": 1234.5, "work_format_version": version,
        "message": {"role": "tool", "tool_call_id": "tool-call", "content": "unpublished result"},
    }))
}

fn broken_work_digest() -> Value {
    let mut payload = tool_card(1);
    payload["occurred_at"] = json!(5);
    payload
}

fn replace_work(payload: &Value) -> String {
    format!("UPDATE view_timeline SET payload='{payload}' WHERE {WORK_CARD}")
}

fn continuation() -> DirectoryWindow {
    DirectoryWindow { after: Some("c-09".into()), upper: Some("c-10".into()) }
}

async fn lease(store: &impl LeaseStore) -> LeaseToken {
    store.acquire_lease(CALLER.session_id, CALLER.agent_id, "fixture").await.unwrap().unwrap().token
}

async fn assert_directory(
    store: &(impl SubagentDirectoryStore + ConfigProvenanceStore),
    token: &LeaseToken,
    expected_title: &str,
) {
    assert!(store.config_provenance(CALLER).await.unwrap().is_some());
    for caller in [
        ConfigProvenanceScope { agent_id: "c-00", ..CALLER },
        ConfigProvenanceScope { product_id: "other", ..CALLER },
        ConfigProvenanceScope { config_seq: NonZeroU64::new(2).unwrap(), ..CALLER },
    ] {
        assert!(store.config_provenance(caller).await.unwrap().is_none());
        assert!(matches!(store.subagent_directory(caller, token, DirectoryWindow::default()).await, Err(StoreError::Forbidden)));
    }
    let page = store.subagent_directory(CALLER, token, DirectoryWindow::default()).await.unwrap();
    assert_eq!(page.total, 11);
    assert_eq!(page.upper.as_deref(), Some("c-10"));
    assert_eq!(page.agents.len(), 11); // Includes the one-row lookahead.
    // Empty pages still carry caller authority and the original upper bound;
    // the outer join must not manufacture an agent from the proof row.
    for (ceiling, expected_total) in [("c-10", 11), ("a", 0)] {
        let end = DirectoryWindow { after: Some(ceiling.into()), upper: Some(ceiling.into()) };
        let empty = store.subagent_directory(CALLER, token, end).await.unwrap();
        assert_eq!(empty.upper.as_deref(), Some(ceiling));
        assert_eq!(empty.total, expected_total);
        assert!(empty.agents.is_empty());
    }
    assert_eq!(page.agents[0].title.as_deref(), Some("task 0"));
    assert_eq!(page.agents[0].state, "dispatched");
    assert!(page.agents[0].work.is_none());
    assert_eq!(page.agents[9].state, "running");
    assert_eq!(page.agents[9].run_id.as_deref(), Some("run-9"));
    assert!(page.agents[9].work.is_none());
    assert_eq!(page.agents[10].work.as_ref().unwrap().item_id, "tool:tool-call");
    let next = store.subagent_directory(CALLER, token, continuation()).await.unwrap();
    let [agent] = next.agents.as_slice() else { panic!("expected one remaining agent"); };
    assert_eq!(agent.agent_id, "c-10");
    assert_eq!(agent.title.as_deref(), Some(expected_title));
    assert_eq!(agent.stop_reason.as_ref().unwrap()["text"], "owner reason");
    let work = agent.work.as_ref().unwrap();
    assert_eq!(work.item_id, "tool:tool-call");
    assert_eq!(work.last_seq, 6);
    assert_eq!(work.occurred_at, 1234.5);
    assert_eq!(work.text, "Read: completed");
}

// @scenario subagent-resume-mysql-text-columns@bd93af862abc66bd
// @proves SA-05
async fn assert_resume_snapshot(store: &impl SubagentDirectoryStore, token: &LeaseToken) {
    let snapshot = store.child_resume_snapshot(CALLER, token, "c-10").await.unwrap();
    assert_eq!(snapshot.definition_name, "worker");
}

async fn assert_future_format(store: &impl SubagentDirectoryStore, token: &LeaseToken) {
    assert!(matches!(store.subagent_directory(CALLER, token, continuation()).await, Err(StoreError::UnsupportedJournalFormat)));
}

async fn assert_broken_digest(store: &impl SubagentDirectoryStore, token: &LeaseToken) {
    assert!(matches!(store.subagent_directory(CALLER, token, continuation()).await, Err(StoreError::InconsistentState)));
}

async fn assert_lost_lease(store: &(impl SubagentDirectoryStore + ConfigProvenanceStore + LeaseStore), token: &LeaseToken) {
    assert!(store.release_lease(CALLER.session_id, CALLER.agent_id, token).await.unwrap());
    assert!(store.config_provenance(CALLER).await.unwrap().is_some());
    assert!(matches!(store.subagent_directory(CALLER, token, continuation()).await, Err(StoreError::Forbidden)));
}

async fn assert_revoked(store: &(impl SubagentDirectoryStore + ConfigProvenanceStore), token: &LeaseToken) {
    assert!(store.config_provenance(CALLER).await.unwrap().is_none());
    assert!(matches!(store.subagent_directory(CALLER, token, continuation()).await, Err(StoreError::Forbidden)));
}
