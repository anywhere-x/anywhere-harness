use rusqlite::{OptionalExtension, Transaction, params};

use crate::store::StoreError;

/// Reserve a contiguous range in the session's write transaction. The subject's
/// last fact can be behind the main row when another subject wrote in between.
/// Returns the head before the reservation, which is the input to the commit plan.
pub(super) fn reserve(
    tx: &Transaction<'_>,
    product_id: &str,
    session: &str,
    preceding: u64,
    count: usize,
) -> Result<u64, StoreError> {
    let count = i64::try_from(count).map_err(|_| StoreError::InconsistentState)?;
    let preceding = i64::try_from(preceding).map_err(|_| StoreError::InconsistentState)?;
    if count == 0 {
        return Err(StoreError::InconsistentState);
    }
    let previous: i64 = tx
        .prepare_cached(
            "UPDATE view_agent SET journal_head = journal_head + ?2
             WHERE session_id = ?1 AND product_id = ?5 AND parent_agent_id IS NULL AND creation_state = 'created'
               AND journal_head > 0 AND journal_head >= ?3 AND journal_head <= ?4
             RETURNING journal_head - ?2",
        )?
        .query_row(params![session, count, preceding, i64::MAX - count, product_id], |row| row.get(0))
        .optional()?
        .ok_or(StoreError::InconsistentState)?;
    u64::try_from(previous).map_err(|_| StoreError::InconsistentState)
}
