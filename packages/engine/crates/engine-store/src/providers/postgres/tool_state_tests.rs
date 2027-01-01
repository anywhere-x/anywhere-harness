use std::{env, num::NonZeroU32, time::{Duration, SystemTime, UNIX_EPOCH}};

use serde_json::json;
use sqlx_core::connection::Connection;
use sqlx_postgres::PgConnectOptions;

use super::{super::PostgresProvider, *};

#[tokio::test]
async fn same_local_coordinates_keep_tool_state_separate_by_product() {
    let dsn = env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required");
    let options: PgConnectOptions = dsn.parse().unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let schema = format!("tool_scope_{}_{nonce}", std::process::id());
    let options = super::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(async move {
        let provider = PostgresProvider::connect(
            options,
            NonZeroU32::MIN,
            Duration::from_secs(8),
        )
        .await
        .unwrap();
        provider.initialize_schema().await.unwrap();
        provider.write(None, |connection| {
            Box::pin(async move {
                let entry = |product| ToolStateEntry {
                    value: json!({ "product": product }),
                    updated_run: "run".into(),
                    updated_step: 1,
                };
                for product in ["first", "second"] {
                    let change = ToolStateChange {
                        key: "tool".into(),
                        entry: Some(entry(product)),
                    };
                    apply(connection, product, "session", "agent", &[change]).await?;
                }
                for product in ["first", "second"] {
                    let state = read(connection, product, "session", "agent").await?;
                    assert_eq!(state.get("tool"), Some(&entry(product)));
                }
                install(connection, "first", "session", "agent", &ToolState::new(), true).await?;
                assert!(read(connection, "first", "session", "agent").await?.is_empty());
                let retained = read(connection, "second", "session", "agent").await?;
                assert_eq!(retained.get("tool"), Some(&entry("second")));
                Ok(())
            })
        })
        .await
        .unwrap();
        provider.write(None, |connection| {
            Box::pin(async move {
                query("ALTER TABLE view_tool_state DROP CONSTRAINT view_tool_state_pkey,
                       ADD PRIMARY KEY (session_id, agent_id, key)")
                    .execute(connection).await.map_err(StoreError::backend)?;
                Ok(())
            })
        }).await.unwrap();
        assert!(matches!(provider.initialize_schema().await, Err(StoreError::UnsupportedDatabase)));
    }).await;
    super::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}
