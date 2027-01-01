use std::{env, num::NonZeroU32, time::Duration};

use serde_json::json;
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    query_scalar::query_scalar,
};
use sqlx_mysql::MySqlConnectOptions;

use super::*;
use crate::providers::mysql::{MysqlProvider, run::read_snapshot_views, run_state::Target};

#[tokio::test]
async fn mysql_isolates_tool_state_for_products_with_the_same_local_ids() {
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("requires a private MySQL fixture")
        .parse::<MySqlConnectOptions>()
        .unwrap()
        .disable_statement_logging();
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = query_scalar("SELECT HEX(RANDOM_BYTES(16))")
        .fetch_one(&mut setup)
        .await
        .unwrap();
    assert!(nonce.len() == 32 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("tool_state_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move {
        let provider = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await
            .unwrap();
        provider.initialize_schema().await.unwrap();
        let mut conn = provider.checkout().await.unwrap();
        let session = "𐀀".repeat(190);
        let agent = "𐀁".repeat(190);
        let target = Target { session_id: &session, agent_id: &agent };
        let key = "𐀂".repeat(380);
        let first = "𐀃".repeat(190);
        let second = "𐀄".repeat(190);
        let entry = |value| ToolStateEntry {
            value: json!({ "value": value }),
            updated_run: "run".into(),
            updated_step: 1,
        };
        for (product, value) in [(&first, 1), (&second, 2), (&first, 3)] {
            apply(&mut conn, product, &session, &agent, &[ToolStateChange {
                key: key.clone(),
                entry: Some(entry(value)),
            }]).await.unwrap();
        }
        let first_views = read_snapshot_views(&mut conn, target, &first, None).await.unwrap();
        let second_views = read_snapshot_views(&mut conn, target, &second, None).await.unwrap();
        assert_eq!(first_views.tool_state.get(&key), Some(&entry(3)));
        assert_eq!(second_views.tool_state.get(&key), Some(&entry(2)));

        install(&mut conn, &first, &session, &agent, &ToolState::new(), true).await.unwrap();
        let first_views = read_snapshot_views(&mut conn, target, &first, None).await.unwrap();
        let second_views = read_snapshot_views(&mut conn, target, &second, None).await.unwrap();
        assert!(first_views.tool_state.is_empty());
        assert_eq!(second_views.tool_state.get(&key), Some(&entry(2)));

        apply(&mut conn, &second, &session, &agent, &[ToolStateChange {
            key,
            entry: None,
        }]).await.unwrap();
        let second_views = read_snapshot_views(&mut conn, target, &second, None).await.unwrap();
        assert!(second_views.tool_state.is_empty());

        query("ALTER TABLE view_tool_state DROP INDEX view_tool_state_identity")
            .execute(&mut *conn)
            .await
            .unwrap();
        conn.finish_autocommit_read().await.unwrap();
        assert!(matches!(
            provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase),
        ));
    })
    .await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    result.unwrap();
}
