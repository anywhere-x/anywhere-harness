use sqlx_core::query::query;
use sqlx_mysql::MySqlConnection;

use crate::store::{StoreError, ToolState, ToolStateChange, ToolStateEntry};

use super::database::backend;

pub(super) async fn apply(
    conn: &mut MySqlConnection, product: &str, session: &str, agent: &str, changes: &[ToolStateChange],
) -> Result<(), StoreError> {
    for change in changes {
        if let Some(entry) = &change.entry {
            put(conn, product, session, agent, &change.key, entry).await?;
        } else {
            query(
                "DELETE FROM view_tool_state WHERE product_id = ? AND session_id = ? AND agent_id = ?
                 AND key_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                 AND CAST(`key` AS BINARY) = CAST(? AS BINARY)",
            )
            .bind(product)
            .bind(session)
            .bind(agent)
            .bind(&change.key)
            .bind(&change.key)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        }
    }
    Ok(())
}

pub(super) async fn install(
    conn: &mut MySqlConnection, product: &str, session: &str, agent: &str, state: &ToolState, replace: bool,
) -> Result<(), StoreError> {
    if replace {
        query("DELETE FROM view_tool_state WHERE product_id = ? AND session_id = ? AND agent_id = ?")
            .bind(product).bind(session).bind(agent).execute(&mut *conn).await.map_err(backend)?;
    }
    for (key, entry) in state {
        put(conn, product, session, agent, key, entry).await?;
    }
    Ok(())
}

async fn put(
    conn: &mut MySqlConnection, product: &str, session: &str, agent: &str, key: &str, entry: &ToolStateEntry,
) -> Result<(), StoreError> {
    let step = i64::try_from(entry.updated_step).map_err(|_| StoreError::InconsistentState)?;
    query(
        // A digest collision fails the NOT NULL constraint in the provider's
        // strict SQL mode. Compare the complete key before replacing a value.
        "INSERT INTO view_tool_state (product_id, session_id, agent_id, `key`, value, updated_run, updated_step)
         VALUES (?, ?, ?, ?, ?, ?, ?) AS incoming ON DUPLICATE KEY UPDATE
         value = CASE WHEN CAST(view_tool_state.`key` AS BINARY) = CAST(incoming.`key` AS BINARY)
                      THEN incoming.value END,
         updated_run = incoming.updated_run, updated_step = incoming.updated_step",
    )
    .bind(product)
    .bind(session)
    .bind(agent)
    .bind(key)
    .bind(entry.value.to_string())
    .bind(&entry.updated_run)
    .bind(step)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "tool_state_tests.rs"]
mod tests;
