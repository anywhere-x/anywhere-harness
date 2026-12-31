use std::{env, num::NonZeroU32, time::Duration};

use serde_json::json;
use sqlx_core::connection::{ConnectOptions, Connection};
use sqlx_mysql::MySqlConnectOptions;

use super::*;
use crate::store::{CrossAgentDeliveryStore, ProductSource, QueueSubagentStop};

#[tokio::test]
#[ignore = "requires an isolated loopback MySQL fixture"]
async fn stop_replay_preserves_outbox_for_wrong_run() {
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set an isolated loopback MySQL fixture")
        .parse::<MySqlConnectOptions>()
        .expect("invalid isolated fixture options")
        .disable_statement_logging();
    assert_eq!(options.get_host(), "127.0.0.1");
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("contract_stop_replay_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {schema}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let test = tokio::spawn(test_stop_replay(options.database(&schema))).await;
    query(&format!("DROP DATABASE {schema}"))
        .execute(&mut setup)
        .await
        .unwrap();
    test.unwrap();
}

async fn test_stop_replay(options: MySqlConnectOptions) {
    let provider =
        MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(5))
            .await
            .unwrap();
    provider.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    query(
        "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES ('fixture', 'fixture', 'fixture', 'fixture')",
    )
    .execute(&mut inspect)
    .await
    .unwrap();
    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
             creation_state, status, run_id, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('session', 'parent', 'fixture', NULL, 'created', 'idle', NULL, 1, 1, 1, 0),
                ('session', 'child', 'fixture', 'parent', 'created', 'idle', 'run-expected', 1, 1, 1, 0)",
    )
    .execute(&mut inspect)
    .await
    .unwrap();
    let id = provider
        .enqueue_subagent_stop(QueueSubagentStop {
            product: ProductSource {
                product_id: "fixture",
                product_auth_version: 1,
                product_key_version: 1,
                expires_at: f64::MAX,
            },
            session_id: "session",
            child_agent_id: "child",
        })
        .await
        .unwrap()
        .unwrap();
    let claim = provider.claim_delivery(&id).await.unwrap().unwrap();
    let content = json!({
        "outcome": "interrupted",
        "stop_reason": {"kind": "user_stopped", "text": "fixture"},
    })
    .to_string();
    // Simulate a prior commit using the two projections read during replay.
    // Give the differently cased Run a terminal card so its rejection
    // exercises the Run identity check even when the outcome is valid.
    query(
        "INSERT INTO run_source_identity (product_id, session_id, agent_id, source_key, run_id, kind, seq)
         VALUES ('fixture', 'session', 'child', ?, 'run-Expected', 'run.ended', 2)",
    )
    .bind(&id)
    .execute(&mut inspect)
    .await
    .unwrap();
    query(
        "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq,
             rev, run_id, kind, payload, completed)
         VALUES ('fixture', 'session', 'child', 1, 0, 'run-Expected', 2, 2,
             'run-Expected', 'run', ?, TRUE)",
    )
    .bind(content)
    .execute(&mut inspect)
    .await
    .unwrap();

    // Use the public apply transaction and verify that a rejected replay
    // preserves the original outbox claim, retry state, and declaration.
    const OUTBOX: &str = "SELECT recorded_seq, content, claim_token COLLATE utf8mb4_0900_ai_ci,
                               claim_until, attempts, next_attempt_at FROM delivery_outbox";
    type Outbox = (i64, String, String, f64, i64, f64);
    let before: Outbox = query_as(OUTBOX).fetch_one(&mut inspect).await.unwrap();
    for recorded_run in [Some("run-Expected"), None] {
        query("UPDATE run_source_identity SET run_id = ? WHERE product_id = 'fixture'")
            .bind(recorded_run)
            .execute(&mut inspect)
            .await
            .unwrap();
        let result = provider.apply_delivery(&claim, "pump").await;
        let after: Option<Outbox> = query_as(OUTBOX).fetch_optional(&mut inspect).await.unwrap();
        assert!(
            matches!(result, Err(StoreError::RequestConflict)) && after.as_ref() == Some(&before),
            "expected conflict and the original outbox row, got {result:?}, row present: {}",
            after.is_some(),
        );
    }

    query("UPDATE run_source_identity SET run_id = 'run-expected' WHERE product_id = 'fixture'")
        .execute(&mut inspect)
        .await
        .unwrap();
    query("UPDATE view_timeline SET entry_key = 'run-expected', run_id = 'run-expected' WHERE product_id = 'fixture'")
        .execute(&mut inspect)
        .await
        .unwrap();
    assert!(matches!(
        provider.apply_delivery(&claim, "pump").await.unwrap(),
        DeliveryEffect::Applied { stopped_run: None, inbox: None, .. },
    ));
    let rows: i64 = query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM delivery_outbox")
        .fetch_one(&mut inspect)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}
