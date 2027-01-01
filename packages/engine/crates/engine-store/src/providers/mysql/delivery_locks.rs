//! Lock and read independent delivery claims in an existing write transaction.

use sqlx_core::{error::Error as SqlxError, query_as::query_as, query_scalar::query_scalar};
use sqlx_mysql::{MySqlConnection, MySqlDatabaseError};

use super::{
    DeliveryClaim, DeliveryRow, StoreError, StoredDelivery, backend, comparison_now, validate_claim,
};

use crate::store::start_queue::MAX_GROUP_SIZE;
const GROUP_BYTES: usize = 192 * 1024;

// Keep at most two exact matches per claim. Match across all products and
// kinds so an otherwise unsupported row cannot hide an ambiguous credential.
const LOCATE: &str = "SELECT CAST(r.ordinal AS SIGNED),
    c.product_id COLLATE utf8mb4_0900_ai_ci,
    c.session_id COLLATE utf8mb4_0900_ai_ci, c.recorded_seq
    FROM JSON_TABLE(?, '$[*]' COLUMNS (
        ordinal FOR ORDINALITY,
        delivery_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
        token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR
    )) AS r
    JOIN LATERAL (
        SELECT o.product_id, o.session_id, o.recorded_seq
        FROM delivery_outbox AS o FORCE INDEX (delivery_identity)
        WHERE o.delivery_id_digest = UNHEX(SHA2(CAST(r.delivery_id AS BINARY), 256))
          AND CAST(o.delivery_id AS BINARY) = CAST(r.delivery_id AS BINARY)
          AND o.claim_token = r.token
        LIMIT 2
    ) AS c ON TRUE
    ORDER BY r.ordinal";

macro_rules! coordinates {
    () => {
        "JSON_TABLE(?, '$[*]' COLUMNS (
            lock_order FOR ORDINALITY,
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            recorded_seq BIGINT PATH '$[1]' ERROR ON ERROR,
            delivery_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
            token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[3]' ERROR ON ERROR,
            input_order INTEGER PATH '$[4]' ERROR ON ERROR
        )) AS r"
    };
}

const LOCK_SESSIONS: &str = concat!(
    "SELECT CAST(r.lock_order AS SIGNED) FROM ",
    coordinates!(),
    " STRAIGHT_JOIN view_agent AS m FORCE INDEX (view_agent_main)
        ON m.product_id = ? AND m.main_session_id = r.session_id
     ORDER BY r.lock_order FOR UPDATE OF m NOWAIT"
);

const LOCK_OUTBOX: &str = concat!(
    "SELECT o.recorded_seq FROM ",
    coordinates!(),
    " STRAIGHT_JOIN delivery_outbox AS o FORCE INDEX (PRIMARY)
        ON o.recorded_seq = r.recorded_seq
     ORDER BY r.lock_order FOR UPDATE OF o NOWAIT"
);

// This statement starts after both sets of locks are held. Qualify the
// exact credential and restrict bytes before sending LONGTEXT to the client.
const READ_LOCKED: &str = concat!(
    "SELECT o.delivery_id COLLATE utf8mb4_0900_ai_ci, o.session_id COLLATE utf8mb4_0900_ai_ci,
        o.source_agent COLLATE utf8mb4_0900_ai_ci, o.target_agent COLLATE utf8mb4_0900_ai_ci,
        o.recorded_seq, o.kind COLLATE utf8mb4_0900_ai_ci, o.content, o.source_principal,
        o.claim_token COLLATE utf8mb4_0900_ai_ci, o.claim_until, o.product_id COLLATE utf8mb4_0900_ai_ci
     FROM ", coordinates!(),
    " STRAIGHT_JOIN delivery_outbox AS o FORCE INDEX (PRIMARY)
        ON o.recorded_seq = r.recorded_seq AND o.product_id = ? AND o.session_id = r.session_id
        AND CAST(o.delivery_id AS BINARY) = CAST(r.delivery_id AS BINARY) AND o.claim_token = r.token
     WHERE o.kind IN ('create_subagent', 'resume', 'subagent_message', 'return_result')
       AND o.claim_until > ", comparison_now!(),
    " AND OCTET_LENGTH(o.content) + OCTET_LENGTH(o.delivery_id)
           + COALESCE(OCTET_LENGTH(o.source_principal), 0) + OCTET_LENGTH(o.session_id)
           + OCTET_LENGTH(o.product_id) + OCTET_LENGTH(o.source_agent) + OCTET_LENGTH(o.target_agent)
           + OCTET_LENGTH(o.kind) + OCTET_LENGTH(o.claim_token) <= ?
      AND NOT EXISTS (SELECT 1 FROM archive_block AS b
          WHERE b.product_id = o.product_id AND b.session_id = o.session_id)
      AND NOT EXISTS (SELECT 1 FROM delivery_outbox AS prior FORCE INDEX (delivery_predecessor)
          WHERE prior.product_id = o.product_id AND prior.session_id = o.session_id
            AND prior.source_agent = o.source_agent AND prior.target_agent = o.target_agent
            AND prior.recorded_seq < o.recorded_seq)
     ORDER BY r.input_order"
);

/// The caller owns the READ COMMITTED write transaction and rolls the group back on
/// error. The returned row locks remain held until that transaction ends.
pub(super) async fn lock_group(
    conn: &mut MySqlConnection,
    claims: &[&DeliveryClaim],
) -> Result<Vec<StoredDelivery>, StoreError> {
    let count = claims.len();
    if !(1..=MAX_GROUP_SIZE).contains(&count) {
        return Err(StoreError::RequestConflict);
    }
    let row_budget = GROUP_BYTES / count;
    let mut credentials = Vec::with_capacity(count);
    for claim in claims {
        if claim.delivery_id.len() + claim.token.len() > row_budget
            || validate_claim(claim).is_err()
        {
            return Err(StoreError::RequestConflict);
        }
        credentials.push((&claim.delivery_id, &claim.token));
    }
    let credentials = serde_json::to_string(&credentials).map_err(StoreError::backend)?;
    if credentials.len() > GROUP_BYTES {
        return Err(StoreError::RequestConflict);
    }
    let locations: Vec<(i64, String, String, i64)> = query_as(LOCATE)
        .bind(credentials)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
    let Some((_, product_id, _, _)) = locations.first() else {
        return Err(StoreError::RequestConflict);
    };
    if locations.len() != count
        || locations
            .iter()
            .enumerate()
            .any(|(i, (pos, product, _, _))| *pos != (i + 1) as i64 || product != product_id)
    {
        return Err(StoreError::RequestConflict);
    }

    let mut targets: Vec<_> = locations
        .iter()
        .zip(claims)
        .map(|((pos, _, session, seq), claim)| {
            (session, seq, &claim.delivery_id, &claim.token, pos)
        })
        .collect();
    targets.sort_unstable_by(|a, b| a.0.cmp(b.0));
    if targets.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(StoreError::RequestConflict);
    }
    let targets = serde_json::to_string(&targets).map_err(StoreError::backend)?;
    if targets.len() > GROUP_BYTES {
        return Err(StoreError::RequestConflict);
    }

    let sessions = query_scalar::<_, i64>(LOCK_SESSIONS)
        .bind(&targets)
        .bind(product_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(lock_error)?;
    if sessions.len() != count {
        return Err(StoreError::RequestConflict);
    }
    let outbox = query_scalar::<_, i64>(LOCK_OUTBOX)
        .bind(&targets)
        .fetch_all(&mut *conn)
        .await
        .map_err(lock_error)?;
    if outbox.len() != count {
        return Err(StoreError::RequestConflict);
    }

    let rows: Vec<DeliveryRow> = query_as(READ_LOCKED)
        .bind(targets)
        .bind(product_id)
        .bind(row_budget as u32)
        .fetch_all(conn)
        .await
        .map_err(backend)?;
    if rows.len() != count {
        return Err(StoreError::RequestConflict);
    }
    let rows: Vec<_> = rows.into_iter().map(StoredDelivery::from_row).collect();
    if rows
        .iter()
        .any(|row| !row.claim_until.is_some_and(f64::is_finite))
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(rows)
}

fn lock_error(error: SqlxError) -> StoreError {
    if let SqlxError::Database(database) = &error
        && database
            .try_downcast_ref::<MySqlDatabaseError>()
            .is_some_and(|e| e.number() == 3572)
    {
        return StoreError::RequestConflict;
    }
    backend(error)
}
