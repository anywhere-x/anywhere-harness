//! CP-04/18. Preserve retained Journal coordinates while publishing a summary and reminder.

use serde_json::Value;
use sqlx_core::{query::query, query_as::query_as};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    CompactionProjection, ContextCoordinate, StoreError,
    compaction::projection::{CutEntry, Publication, SUMMARY_ROLE, retained_at},
};

use super::super::{
    database::backend,
    run_state::{Target, sql_sequence, unsigned},
};

pub(in super::super) async fn project_compaction_context(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    seq: u64,
    occurred_at: f64,
    content: &Value,
) -> Result<Option<CompactionProjection>, StoreError> {
    let Some(publication) = Publication::from_fact(content)? else {
        return Ok(None);
    };
    let entries = read_cut_layout(conn, target, product_id).await?;
    if entries.iter().any(|entry| entry.coordinate.seq >= seq) {
        return Err(StoreError::InconsistentState);
    }
    let projection =
        publication.project(seq, occurred_at, retained_at(&entries, publication.cut)?)?;
    let cut_seq = sql_sequence(publication.cut.seq)?;
    let cut_idx = sql_sequence(publication.cut.idx)?;
    let seq = sql_sequence(seq)?;
    let folded = query(
        "UPDATE view_context SET state = 'folded', message = NULL, last_seq = ?
         WHERE session_id = ? AND agent_id = ? AND product_id = ? AND state = 'active'
           AND (seq < ? OR (seq = ? AND idx < ?)
               OR JSON_UNQUOTE(JSON_EXTRACT(message, '$.role')) COLLATE utf8mb4_0900_bin = 'summary-info')",
    )
    .bind(seq)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .bind(cut_seq)
    .bind(cut_seq)
    .bind(cut_idx)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if folded.rows_affected() != (entries.len() - projection.retained.len()) as u64 {
        return Err(StoreError::InconsistentState);
    }

    let inserted = query(
        "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq)
    .bind(sql_sequence(projection.summary.coordinate.idx)?)
    .bind(format!("summary:{seq}"))
    .bind(seq)
    .bind(projection.summary.message.to_string())
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq)
    .bind(sql_sequence(projection.reminder.coordinate.idx)?)
    .bind(format!("notice:{seq}"))
    .bind(seq)
    .bind(projection.reminder.message.to_string())
    .bind(product_id)
    .execute(conn)
    .await
    .map_err(backend)?;
    if inserted.rows_affected() != 2 {
        return Err(StoreError::InconsistentState);
    }
    Ok(Some(projection))
}

async fn read_cut_layout(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Vec<CutEntry>, StoreError> {
    // Only transfer coordinates and dependency identities. Retained bodies can
    // be large and are already present in the Run's committed context.
    type LayoutRow = (
        i64,
        i64,
        Option<String>,
        Option<i64>,
        Option<String>,
        Option<String>,
    );
    let rows = query_as::<_, LayoutRow>(
        "SELECT c.seq, c.idx, c.role_name COLLATE utf8mb4_0900_ai_ci,
                CASE WHEN c.role_name = 'assistant' AND JSON_TYPE(c.tool_calls) = 'ARRAY'
                     THEN CAST(JSON_LENGTH(c.tool_calls) AS SIGNED) END,
                CASE WHEN c.role_name = 'assistant' THEN CAST(
                     COALESCE(JSON_EXTRACT(c.tool_calls, '$[*].id'), JSON_ARRAY())
                     AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci END,
                CASE WHEN c.role_name = 'tool' AND JSON_TYPE(c.tool_result) = 'STRING'
                     THEN JSON_UNQUOTE(c.tool_result) COLLATE utf8mb4_0900_ai_ci END
         FROM (SELECT seq, idx,
                      CASE WHEN JSON_TYPE(JSON_EXTRACT(message, '$.role')) = 'STRING'
                           THEN JSON_UNQUOTE(JSON_EXTRACT(message, '$.role')) COLLATE utf8mb4_0900_bin END AS role_name,
                      JSON_EXTRACT(message, '$.tool_calls') AS tool_calls,
                      JSON_EXTRACT(message, '$.tool_call_id') AS tool_result
               FROM view_context WHERE session_id = ? AND agent_id = ? AND product_id = ? AND state = 'active') AS c
         ORDER BY c.role_name <> 'summary-info', c.seq, c.idx",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    rows.into_iter()
        .map(|(seq, idx, role, call_count, call_ids, result_of)| {
            let role = role.ok_or(StoreError::InconsistentState)?;
            let seq = unsigned(seq)?;
            if seq == 0 || (role == "tool" && result_of.is_none()) {
                return Err(StoreError::InconsistentState);
            }
            let calls = if role == "assistant" {
                let call_ids = call_ids.as_deref().ok_or(StoreError::InconsistentState)?;
                let calls: Vec<String> =
                    serde_json::from_str(call_ids).map_err(|_| StoreError::InconsistentState)?;
                if i64::try_from(calls.len()).ok() != call_count {
                    return Err(StoreError::InconsistentState);
                }
                calls
            } else {
                Vec::new()
            };
            Ok(CutEntry {
                coordinate: ContextCoordinate {
                    seq,
                    idx: unsigned(idx)?,
                },
                summary: role == SUMMARY_ROLE,
                calls,
                result_of,
            })
        })
        .collect()
}
