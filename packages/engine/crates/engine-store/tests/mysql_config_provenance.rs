#![cfg(feature = "database-contract-tests")]

use std::{env, num::{NonZeroU32, NonZeroU64}, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{ChildDispatchScope, ConfigProvenanceScope, ConfigProvenanceStore, LeaseToken},
};
use sqlx_core::{connection::{ConnectOptions, Connection}, query::query, query_scalar::query_scalar};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

#[tokio::test]
async fn mysql_config_provenance_batches_independent_lease_and_source_checks() {
    let options = env::var("ANYWHERE_TEST_MYSQL_URL").expect("isolated MySQL fixture")
        .parse::<MySqlConnectOptions>().unwrap().disable_statement_logging();
    assert_eq!(options.get_host(), "127.0.0.1");
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))").fetch_one(&mut admin).await.unwrap();
    assert!(nonce.len() == 24 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("config_provenance_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
    let result = tokio::spawn(assert_config_provenance_batch(options.database(&database))).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
    result.unwrap();
}

async fn assert_config_provenance_batch(options: MySqlConnectOptions) {
    let store = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
        .await.unwrap();
    store.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    query("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version)
           VALUES ('first', 'fixture', 'fixture', 'fixture', 1), ('second', 'fixture', 'fixture', 'fixture', 2)")
        .execute(&mut inspect).await.unwrap();
    for (product, auth) in [("first", "1"), ("second", "2")] {
        let source = serde_json::json!({
            "product_id": product, "product_auth_version": auth, "product_key_version": "1",
        }).to_string();
        query("INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, run_id,
                   creation_state, status, config, config_seq, source_principal, folded_through, rev, agent_rev, inbox_rev)
               VALUES (?, 'shared', 'main', NULL, 'main-run', 'created', 'running', '{\"fixture\":1}', 3, ?, 3, 1, 1, 0),
                      (?, 'shared', 'child', 'main', 'child-run', 'created', 'running', '{\"fixture\":1}', 3, ?, 3, 1, 1, 0)")
            .bind(product).bind(&source).bind(product).bind(&source).execute(&mut inspect).await.unwrap();
        query("INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
               VALUES (?, 'shared', 'main', ?, 'fixture', UNIX_TIMESTAMP() + 120),
                      (?, 'shared', 'child', ?, 'fixture', UNIX_TIMESTAMP() + 120)")
            .bind(product).bind(format!("{product}-main")).bind(product).bind(format!("{product}-child"))
            .execute(&mut inspect).await.unwrap();
    }
    let seq = NonZeroU64::new(3).unwrap();
    let main = ConfigProvenanceScope { product_id: "first", session_id: "shared", agent_id: "main", config_seq: seq };
    let child = ChildDispatchScope {
        product_id: "second", session_id: "shared", agent_id: "child", config_seq: seq, run_id: "child-run",
    };
    let main_token = LeaseToken::from_test_database("first-main".into());
    let child_token = LeaseToken::from_test_database("second-child".into());
    let foreign_token = LeaseToken::from_test_database("first-child".into());
    let first = store.config_provenance(main).await.unwrap().unwrap();
    let second = store.child_config_provenance(child).await.unwrap().unwrap();
    assert_eq!((&*first.product_id, first.product_auth_version), ("first", 1));
    assert_eq!((&*second.product_id, second.product_auth_version), ("second", 2));

    let before = executed_reads(&mut inspect).await;
    let replies = tokio::join!(
        store.dispatch_child_config_provenance(child, &child_token),
        store.dispatch_child_config_provenance(child, &foreign_token),
        store.dispatch_config_provenance(main, &main_token),
        store.dispatch_child_config_provenance(ChildDispatchScope { run_id: "stale-run", ..child }, &child_token),
        store.config_provenance(ConfigProvenanceScope { config_seq: NonZeroU64::new(4).unwrap(), ..main }),
        store.config_provenance(ConfigProvenanceScope { agent_id: "child", ..main }),
        store.child_config_provenance(ChildDispatchScope { agent_id: "main", run_id: "main-run", ..child }),
        store.config_provenance(ConfigProvenanceScope { product_id: "FIRST", ..main }),
        store.child_config_provenance(child),
    );
    assert_eq!(
        [replies.0.unwrap(), replies.1.unwrap(), replies.2.unwrap(), replies.3.unwrap(),
         replies.4.unwrap(), replies.5.unwrap(), replies.6.unwrap(), replies.7.unwrap(), replies.8.unwrap()],
        [Some(second.clone()), None, Some(first.clone()), None, None, None, None, None, Some(second.clone())],
    );
    assert_eq!(executed_reads(&mut inspect).await - before, 1, "concurrent provenance checks must share one SELECT");

    query("UPDATE products SET product_auth_version = 2 WHERE id = 'first'").execute(&mut inspect).await.unwrap();
    query("UPDATE lease SET expires_at = UNIX_TIMESTAMP() - 1 WHERE product_id = 'second'")
        .execute(&mut inspect).await.unwrap();
    let before = executed_reads(&mut inspect).await;
    let (changed_source, expired_lease, source_only) = tokio::join!(
        store.config_provenance(main),
        store.dispatch_child_config_provenance(child, &child_token),
        store.child_config_provenance(child),
    );
    assert_eq!((changed_source.unwrap(), expired_lease.unwrap(), source_only.unwrap()), (None, None, Some(second)));
    assert_eq!(executed_reads(&mut inspect).await - before, 1);
    let before = executed_reads(&mut inspect).await;
    let overlong = "🦀".repeat(191);
    assert_eq!(store.config_provenance(ConfigProvenanceScope { agent_id: &overlong, ..main }).await.unwrap(), None);
    assert_eq!(executed_reads(&mut inspect).await - before, 1);
}

// One isolated database, one provider socket and this inspection socket.
// Per-thread counters do not depend on global digest capacity or SQL text.
async fn executed_reads(inspect: &mut MySqlConnection) -> u64 {
    query_scalar(
        "SELECT e.COUNT_STAR
         FROM performance_schema.events_statements_summary_by_thread_by_event_name e
         JOIN performance_schema.threads t ON t.THREAD_ID = e.THREAD_ID
         WHERE t.PROCESSLIST_DB = DATABASE() AND t.PROCESSLIST_ID <> CONNECTION_ID()
           AND e.EVENT_NAME = 'statement/com/Execute'",
    ).fetch_one(inspect).await.unwrap()
}
