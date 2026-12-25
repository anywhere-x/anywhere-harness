use crate::store::{StoreError, observe::{InputReceiptStatus, ObserveError, input_result}};
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_mysql::MySqlConnection;
use super::database::backend;

pub(super) async fn read(
    conn: &mut MySqlConnection, product: &str, session: &str, agent: &str, request_id: &str,
) -> Result<InputReceiptStatus, ObserveError> {
    let digest = input_result::key(request_id);
    let pending: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM inbox FORCE INDEX (inbox_input_result_request)
          WHERE product_id = ? AND session_id = ? AND agent_id = ? AND request_digest = ?
            AND BINARY request_id = BINARY ? AND kind = 'user_message' AND input_format IN (2, 3, 4, 5, 6))",
    ).bind(product).bind(session).bind(agent).bind(digest.as_slice()).bind(request_id)
        .fetch_one(&mut *conn).await.map_err(backend)?;
    if pending {
        return Ok(InputReceiptStatus::Queued);
    }
    let row = query_as(
        "SELECT request_id COLLATE utf8mb4_0900_ai_ci, rejected FROM view_input_result
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND request_digest = ?",
    ).bind(product).bind(session).bind(agent).bind(digest.as_slice())
        .fetch_optional(conn).await.map_err(backend)?;
    input_result::status(request_id, row)
}

pub(super) async fn record(
    conn: &mut MySqlConnection, product: &str, session: &str, agent: &str, seq: i64,
    result: (String, bool),
) -> Result<(), StoreError> {
    let (request_id, rejected) = result;
    let digest = input_result::key(&request_id);
    query(
        "INSERT INTO view_input_result (product_id, session_id, agent_id, request_digest, request_id, seq, rejected)
         VALUES (?, ?, ?, ?, ?, ?, ?) AS incoming
         ON DUPLICATE KEY UPDATE rejected = incoming.rejected, seq = incoming.seq",
    ).bind(product).bind(session).bind(agent).bind(digest.as_slice()).bind(request_id).bind(seq).bind(rejected)
        .execute(conn).await.map_err(backend)?;
    Ok(())
}
