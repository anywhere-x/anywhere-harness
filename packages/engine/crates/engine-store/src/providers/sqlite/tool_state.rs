use rusqlite::{Transaction, params};

use crate::store::{StoreError, ToolState, ToolStateChange, ToolStateEntry, tool_state::decode_entry};

pub(super) fn read(
    tx: &Transaction<'_>, product: &str, session: &str, agent: &str,
) -> Result<ToolState, StoreError> {
    let mut statement = tx.prepare_cached(
        "SELECT key, value, updated_run, updated_step FROM view_tool_state
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
    )?;
    let mut rows = statement.query(params![product, session, agent])?;
    let mut state = ToolState::new();
    while let Some(row) = rows.next()? {
        let value: String = row.get(1)?;
        state.insert(row.get(0)?, decode_entry(&value, row.get(2)?, row.get(3)?)?);
    }
    Ok(state)
}

pub(super) fn apply(
    tx: &Transaction<'_>, product: &str, session: &str, agent: &str, changes: &[ToolStateChange],
) -> Result<(), StoreError> {
    for change in changes {
        if let Some(entry) = &change.entry {
            put(tx, product, session, agent, &change.key, entry)?;
        } else {
            tx.prepare_cached(
                "DELETE FROM view_tool_state WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND key = ?4",
            )?.execute(params![product, session, agent, change.key])?;
        }
    }
    Ok(())
}

pub(super) fn install(
    tx: &Transaction<'_>, product: &str, session: &str, agent: &str, state: &ToolState, replace: bool,
) -> Result<(), StoreError> {
    if replace {
        tx.prepare_cached(
            "DELETE FROM view_tool_state WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
        )?.execute(params![product, session, agent])?;
    }
    for (key, entry) in state {
        put(tx, product, session, agent, key, entry)?;
    }
    Ok(())
}

fn put(
    tx: &Transaction<'_>, product: &str, session: &str, agent: &str, key: &str, entry: &ToolStateEntry,
) -> Result<(), StoreError> {
    let step = i64::try_from(entry.updated_step).map_err(|_| StoreError::InconsistentState)?;
    tx.prepare_cached(
        "INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT (product_id, session_id, agent_id, key) DO UPDATE SET
         value = excluded.value, updated_run = excluded.updated_run, updated_step = excluded.updated_step",
    )?.execute(params![product, session, agent, key, entry.value.to_string(), entry.updated_run, step])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use serde_json::json;

    use super::*;

    #[test]
    fn same_local_coordinates_can_store_each_products_tool_state() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(include_str!("schema.sql")).unwrap();
        let tx = connection.transaction().unwrap();
        let entry = |product| ToolStateEntry {
            value: json!({"product": product}),
            updated_run: "run".into(),
            updated_step: 1,
        };
        for product in ["first", "second"] {
            apply(&tx, product, "session", "agent", &[ToolStateChange {
                key: "tool".into(),
                entry: Some(entry(product)),
            }]).unwrap();
        }
        for product in ["first", "second"] {
            let state = read(&tx, product, "session", "agent").unwrap();
            assert_eq!(state.get("tool"), Some(&entry(product)));
        }
        install(&tx, "first", "session", "agent", &ToolState::new(), true).unwrap();
        assert!(read(&tx, "first", "session", "agent").unwrap().is_empty());
        let retained = read(&tx, "second", "session", "agent").unwrap();
        assert_eq!(retained.get("tool"), Some(&entry("second")));
    }
}
