use sqlx_core::{query::query, query_as::query_as};
use sqlx_postgres::PgConnection;

use crate::store::{StoreError, ToolState, ToolStateChange, ToolStateEntry, tool_state::decode_entry};

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "../../../tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

pub(super) async fn read(
    conn: &mut PgConnection, product: &str, session: &str, agent: &str,
) -> Result<ToolState, StoreError> {
    let rows: Vec<(String, String, String, i64)> = query_as(
        "SELECT key, value, updated_run, updated_step FROM view_tool_state
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
    ).bind(product).bind(session).bind(agent).fetch_all(conn).await.map_err(StoreError::backend)?;
    rows.into_iter().map(|(key, value, run, step)| Ok((key, decode_entry(&value, run, step)?))).collect()
}

pub(super) async fn apply(
    conn: &mut PgConnection, product: &str, session: &str, agent: &str, changes: &[ToolStateChange],
) -> Result<(), StoreError> {
    for change in changes {
        if let Some(entry) = &change.entry {
            put(conn, product, session, agent, &change.key, entry).await?;
        } else {
            query(
                "DELETE FROM view_tool_state WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND key = $4",
            ).bind(product).bind(session).bind(agent).bind(&change.key)
                .execute(&mut *conn).await.map_err(StoreError::backend)?;
        }
    }
    Ok(())
}

pub(super) async fn install(
    conn: &mut PgConnection, product: &str, session: &str, agent: &str, state: &ToolState, replace: bool,
) -> Result<(), StoreError> {
    if replace {
        query("DELETE FROM view_tool_state WHERE product_id = $1 AND session_id = $2 AND agent_id = $3")
            .bind(product).bind(session).bind(agent).execute(&mut *conn).await.map_err(StoreError::backend)?;
    }
    for (key, entry) in state {
        put(conn, product, session, agent, key, entry).await?;
    }
    Ok(())
}

async fn put(
    conn: &mut PgConnection, product: &str, session: &str, agent: &str, key: &str, entry: &ToolStateEntry,
) -> Result<(), StoreError> {
    let step = i64::try_from(entry.updated_step).map_err(|_| StoreError::InconsistentState)?;
    query(
        "INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (product_id, session_id, agent_id, key) DO UPDATE SET
         value = excluded.value, updated_run = excluded.updated_run, updated_step = excluded.updated_step",
    ).bind(product).bind(session).bind(agent).bind(key)
        .bind(entry.value.to_string()).bind(&entry.updated_run).bind(step)
        .execute(conn).await.map_err(StoreError::backend)?;
    Ok(())
}

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests {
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
}
