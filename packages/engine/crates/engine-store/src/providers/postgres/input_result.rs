use crate::store::{StoreError, observe::{InputReceiptStatus, ObserveError, input_result}};
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::PgConnection;
use super::database::query_error;

pub(super) async fn read(
    conn: &mut PgConnection, product: &str, session: &str, agent: &str, request_id: &str,
) -> Result<InputReceiptStatus, ObserveError> {
    // The digest index narrows this to one point; the row's own request bytes
    // confirm it. Internal rows (format 1) carry no product request identity.
    let pending: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM inbox WHERE product_id = $1 AND session_id = $2
              AND agent_id = $3 AND request_id = $4 AND request_digest = $5
              AND kind = 'user_message' AND input_format IN (2, 3, 4, 5, 6))",
    ).bind(product).bind(session).bind(agent).bind(request_id)
        .bind(input_result::key(request_id).as_slice())
        .fetch_one(&mut *conn).await.map_err(query_error)?;
    if pending {
        return Ok(InputReceiptStatus::Queued);
    }
    let row = query_as(
        "SELECT request_id, rejected FROM view_input_result
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND request_digest = $4",
    ).bind(product).bind(session).bind(agent).bind(input_result::key(request_id).as_slice())
        .fetch_optional(conn).await.map_err(query_error)?;
    input_result::status(request_id, row)
}

pub(super) struct ResultWrite {
    pub(super) session_id: String,
    pub(super) agent_id: String,
    pub(super) seq: i64,
    pub(super) result: (String, bool),
}

pub(super) async fn record(
    conn: &mut PgConnection, product: &str, session: &str, agent: &str, seq: i64,
    result: (String, bool),
) -> Result<(), StoreError> {
    record_group(conn, product, &[ResultWrite { session_id: session.into(), agent_id: agent.into(), seq, result }]).await
}

// Group members own different sessions. The ordinary reader keeps its per-
// input order by calling the same writer with a single projection.
pub(super) async fn record_group(
    conn: &mut PgConnection, product: &str, writes: &[ResultWrite],
) -> Result<(), StoreError> {
    if writes.is_empty() { return Ok(()); }
    if writes.windows(2).any(|pair| pair[0].session_id >= pair[1].session_id) {
        return Err(StoreError::InconsistentState);
    }
    let result = query(
        "INSERT INTO view_input_result (product_id, session_id, agent_id, request_digest, request_id, seq, rejected)
         SELECT $1, p.sid, p.aid, p.digest, p.request_id, p.seq, p.rejected
         FROM unnest($2::text[], $3::text[], $4::bytea[], $5::text[], $6::bigint[], $7::boolean[])
             AS p(sid,aid,digest,request_id,seq,rejected)
         ON CONFLICT (product_id, session_id, agent_id, request_digest)
         DO UPDATE SET seq = excluded.seq, rejected = excluded.rejected",
    ).bind(product)
        .bind(writes.iter().map(|w| w.session_id.as_str()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.agent_id.as_str()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| input_result::key(&w.result.0).to_vec()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.result.0.as_str()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.seq).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.result.1).collect::<Vec<_>>())
        .execute(conn).await.map_err(query_error)?;
    if result.rows_affected() != writes.len() as u64 { return Err(StoreError::InconsistentState); }
    Ok(())
}
