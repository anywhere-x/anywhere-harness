use crate::store::{StoreError, observe::{InputReceiptStatus, ObserveError, input_result}};
use rusqlite::{OptionalExtension, Transaction, params};

pub(super) fn read(
    conn: &Transaction<'_>, product: &str, session: &str, agent: &str, request_id: &str,
) -> Result<InputReceiptStatus, ObserveError> {
    // `inbox_pending_request` makes the pending probe one point lookup per
    // (agent, request); SQLite compares the request ID byte for byte, and the
    // format predicate keeps engine-internal rows out of a match.
    let pending: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM inbox INDEXED BY inbox_pending_request
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND request_id = ?4
               AND kind = 'user_message' AND input_format IN (2, 3, 4, 5, 6))",
        params![product, session, agent, request_id], |row| row.get(0),
    )?;
    if pending {
        return Ok(InputReceiptStatus::Queued);
    }
    let row = conn.query_row(
        "SELECT request_id, rejected FROM view_input_result
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND request_digest = ?4",
        params![product, session, agent, input_result::key(request_id).as_slice()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    input_result::status(request_id, row)
}

pub(super) fn record(
    conn: &Transaction<'_>, product: &str, session: &str, agent: &str, seq: i64,
    result: (String, bool),
) -> Result<(), StoreError> {
    let (request_id, rejected) = result;
    let digest = input_result::key(&request_id);
    conn.prepare_cached(
        "INSERT INTO view_input_result (product_id, session_id, agent_id, request_digest, request_id, seq, rejected)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT (product_id, session_id, agent_id, request_digest)
         DO UPDATE SET seq = excluded.seq, rejected = excluded.rejected",
    )?.execute(params![product, session, agent, digest.as_slice(), request_id, seq, rejected])?;
    Ok(())
}
