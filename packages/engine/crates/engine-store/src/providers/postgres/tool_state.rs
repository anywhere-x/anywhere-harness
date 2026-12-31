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
#[path = "tool_state_tests.rs"]
mod tests;
