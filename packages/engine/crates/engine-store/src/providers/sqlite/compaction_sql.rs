//! SQLite projection shared by live compaction and isolated SQL tests.

use rusqlite::{Row, Transaction, params};
use serde_json::Value;

use crate::store::{
    ActiveContextEntry, CompactionProjection, ContextCoordinate, StoreError,
    compaction::projection::{CutEntry, Publication, SUMMARY_ROLE, retained_at},
};

/// Apply the coordinate range and new projections inside the caller's own
/// commit or verified-history rebuild transaction.
pub(super) fn project(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    seq: u64,
    occurred_at: f64,
    content: &Value,
) -> Result<Option<CompactionProjection>, StoreError> {
    let Some(publication) = Publication::from_fact(content)? else {
        return Ok(None);
    };
    let entries = read_cut_layout(tx, product_id, session_id, agent_id)?;
    if entries.iter().any(|entry| entry.coordinate.seq >= seq) {
        return Err(StoreError::InconsistentState);
    }
    let retained = retained_at(&entries, publication.cut)?;
    let projection = publication.project(seq, occurred_at, retained)?;
    let cut = publication.cut;
    let folded = tx
        .prepare_cached(
            "UPDATE view_context SET state = 'folded', message = NULL, last_seq = ?5
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?6 AND state = 'active'
           AND ((seq, idx) < (?3, ?4) OR message ->> '$.role' = 'summary-info')",
        )?
        .execute(params![
            session_id,
            agent_id,
            sql_number(cut.seq)?,
            sql_number(cut.idx)?,
            sql_number(seq)?,
            product_id,
        ])?;
    if folded != entries.len() - projection.retained.len() {
        return Err(StoreError::InconsistentState);
    }
    let mut insert = tx.prepare_cached(
        "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?3, ?6, ?7)",
    )?;
    for (key, entry) in [
        ("summary", &projection.summary),
        ("notice", &projection.reminder),
    ] {
        if insert.execute(params![
            session_id,
            agent_id,
            sql_number(seq)?,
            sql_number(entry.coordinate.idx)?,
            format!("{key}:{seq}"),
            entry.message.to_string(),
            product_id,
        ])? != 1
        {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(Some(projection))
}

fn read_cut_layout(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Vec<CutEntry>, StoreError> {
    let mut query = tx.prepare_cached(
        "SELECT seq, idx, message ->> '$.role' AS role,
                CASE WHEN message ->> '$.role' = 'assistant' AND json_type(message, '$.tool_calls') = 'array'
                  THEN (SELECT json_group_array(value ->> '$.id') FROM json_each(view_context.message, '$.tool_calls'))
                END,
                CASE WHEN message ->> '$.role' = 'tool' THEN message ->> '$.tool_call_id' END
         FROM view_context WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND state = 'active'
         ORDER BY role <> 'summary-info', seq, idx",
    )?;
    let mut rows = query.query(params![session_id, agent_id, product_id])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let role = row.get::<_, String>(2)?;
        let calls = if role == "assistant" {
            let body = row
                .get::<_, Option<String>>(3)?
                .ok_or(StoreError::InconsistentState)?;
            serde_json::from_str(&body).map_err(|_| StoreError::InconsistentState)?
        } else {
            Vec::new()
        };
        let result_of = row.get::<_, Option<String>>(4)?;
        if role == "tool" && result_of.is_none() {
            return Err(StoreError::InconsistentState);
        }
        entries.push(CutEntry {
            coordinate: coordinate(row)?,
            summary: role == SUMMARY_ROLE,
            calls,
            result_of,
        });
    }
    Ok(entries)
}

pub(super) fn read_active(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Vec<ActiveContextEntry>, StoreError> {
    let mut query = tx.prepare_cached(
        "SELECT seq, idx, message FROM view_context WHERE session_id = ?1 AND agent_id = ?2
          AND product_id = ?3 AND state = 'active' ORDER BY (message ->> '$.role') <> 'summary-info', seq, idx",
    )?;
    let mut rows = query.query(params![session_id, agent_id, product_id])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let coordinate = coordinate(row)?;
        let body: String = row.get(2)?;
        let message: Value =
            serde_json::from_str(&body).map_err(|_| StoreError::InconsistentState)?;
        if coordinate.seq == 0 || !message.is_object() {
            return Err(StoreError::InconsistentState);
        }
        entries.push(ActiveContextEntry {
            coordinate,
            message,
        });
    }
    Ok(entries)
}

fn coordinate(row: &Row<'_>) -> rusqlite::Result<ContextCoordinate> {
    let number = |index| {
        let value: i64 = row.get(index)?;
        u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
    };
    Ok(ContextCoordinate {
        seq: number(0)?,
        idx: number(1)?,
    })
}

fn sql_number(n: u64) -> Result<i64, StoreError> {
    i64::try_from(n).map_err(|_| StoreError::InconsistentState)
}
