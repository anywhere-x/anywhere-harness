//! Batched first admission for delivery effects under the caller's session fences.

use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    InternalInboxMessage, InternalInboxReceipt, StoreError,
    internal_inbox::group::{self, DeliveryInput, LockedHead},
};

use super::super::{database::db_now, delivery_intake, wake};
use super::StoredDelivery;

// The same ordered, byte-exact scope drives preflight and both receipt statements.
macro_rules! scope {
    () => {
        "JSON_TABLE(?, '$[*]' COLUMNS (
            ordinal FOR ORDINALITY,
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
            source_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR
        )) AS scope"
    };
}

// Any occupied digest goes through single admission, including a digest collision.
const PREFLIGHT: &str = concat!(
    "SELECT CAST(scope.ordinal AS SIGNED), a.rev, a.parent_agent_id COLLATE utf8mb4_0900_ai_ci, m.rev
     FROM ", scope!(),
    " STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
        ON a.session_id = scope.session_id AND a.agent_id = scope.agent_id
       AND a.product_id = ? AND a.creation_state = 'created'
      LEFT JOIN view_agent AS m
        ON m.product_id = a.product_id AND m.main_session_id = a.session_id
       AND m.agent_id = a.parent_agent_id AND m.creation_state = 'created'
      LEFT JOIN archive_block AS b ON b.product_id = a.product_id AND b.session_id = a.session_id
      LEFT JOIN inbox AS i FORCE INDEX (inbox_source)
        ON i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id
       AND i.source_key_digest = UNHEX(SHA2(CAST(scope.source_key AS BINARY), 256))
      LEFT JOIN run_source_identity AS j FORCE INDEX (run_source_identity_key)
        ON j.product_id = a.product_id AND j.session_id = a.session_id AND j.agent_id = a.agent_id
       AND j.source_key_digest = UNHEX(SHA2(CAST(scope.source_key AS BINARY), 256))
      WHERE b.session_id IS NULL AND i.arrival IS NULL AND j.seq IS NULL
      ORDER BY scope.ordinal FOR UPDATE OF a NOWAIT",
);

macro_rules! inbox_lookup {
    () => {
        concat!(
            " FROM ", scope!(),
            " STRAIGHT_JOIN inbox AS i FORCE INDEX (inbox_source)
               ON i.product_id = ? AND i.session_id = scope.session_id AND i.agent_id = scope.agent_id
              AND ", crate::providers::mysql::run_facts::journal_source_matches!(i, "scope.source_key"),
        )
    };
}

pub(in crate::providers::mysql) const WRITE_RECEIPTS: &str = concat!(
    "INSERT INTO inbox_receipt (arrival, received_at) SELECT i.arrival, ",
    db_now!(),
    inbox_lookup!(),
);

const WRITE_REVISIONS: &str =
    "UPDATE view_agent AS a FORCE INDEX (PRIMARY) JOIN JSON_TABLE(?, '$[*]' COLUMNS (
          session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
          agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
          parent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
          previous_rev BIGINT PATH '$[3]' ERROR ON ERROR,
          next_rev BIGINT PATH '$[4]' ERROR ON ERROR,
          inbox_changed INT PATH '$[5]' ERROR ON ERROR,
          directory_rev BIGINT PATH '$[6]' ERROR ON ERROR
      )) AS change_row
        ON a.session_id = change_row.session_id AND a.agent_id = change_row.agent_id
       AND a.product_id = ? AND a.creation_state = 'created' AND a.rev = change_row.previous_rev
       AND a.parent_agent_id <=> change_row.parent_id
      SET a.rev = change_row.next_rev,
          a.agent_rev = IF(change_row.inbox_changed, change_row.next_rev, a.agent_rev),
          a.inbox_rev = IF(change_row.inbox_changed, change_row.next_rev, a.inbox_rev),
          a.subagent_change_rev = COALESCE(change_row.directory_rev, a.subagent_change_rev)";

mod receipt_query {
    // runnable_agent! expands sibling module paths relative to its invocation.
    pub(super) const SQL: &str = concat!(
        "SELECT CAST(scope.ordinal AS SIGNED), i.arrival, r.received_at, (",
        super::wake::runnable_agent!(), ") IS TRUE",
        inbox_lookup!(),
        " JOIN inbox_receipt AS r ON r.arrival = i.arrival
          JOIN view_agent AS a ON a.product_id = i.product_id AND a.session_id = i.session_id
             AND a.agent_id = i.agent_id AND a.creation_state = 'created'
          ORDER BY scope.ordinal",
    );
}
pub(in crate::providers::mysql) const READ_RECEIPTS: &str = receipt_query::SQL;

pub(super) async fn put(
    conn: &mut MySqlConnection,
    rows: &[StoredDelivery],
    messages: &[InternalInboxMessage],
) -> Result<Vec<InternalInboxReceipt>, StoreError> {
    if rows.len() != messages.len() {
        return Err(StoreError::RequestConflict);
    }
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    let product = &first.product_id;
    let payloads = group::prepare(product, rows.iter().zip(messages).map(|(row, message)| DeliveryInput {
        product: &row.product_id, session: &row.session_id, agent: &row.target_agent,
        source: &row.source_agent, id: &row.delivery_id, kind: &row.kind, message,
    }))?;
    let keys: Vec<_> = payloads.iter().map(|p| (p.input.session, p.input.agent, &p.input.message.source_key)).collect();
    let keys = serde_json::to_string(&keys).map_err(|_| StoreError::RequestConflict)?;
    let heads: Vec<LockedHead> = query_as(PREFLIGHT)
        .bind(&keys)
        .bind(product)
        .fetch_all(&mut *conn)
        .await
        .map_err(|_| StoreError::RequestConflict)?;
    let plan = group::plan(&payloads, &heads)?;
    let revisions: Vec<_> = plan.changes.iter().map(|r| (
        r.session, r.agent, r.parent, r.version.previous, r.version.committed,
        u8::from(r.inbox_changed), r.directory_rev,
    )).collect();
    let revision_count = revisions.len();
    let revisions = serde_json::to_string(&revisions).map_err(|_| StoreError::RequestConflict)?;

    let mut insert = QueryBuilder::<MySql>::new(
        "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body,
            wake, config, request_id, source_principal, metadata, origin, requested_wake) ",
    );
    insert.push_values(
        &payloads,
        |mut out, payload| {
            let message = payload.input.message;
            out.push_bind(product)
                .push_bind(payload.input.session)
                .push_bind(payload.input.agent)
                .push_bind(&message.source_key)
                .push_bind(message.kind.as_str())
                .push_bind(&message.title)
                .push_bind(&message.body)
                .push_bind(message.wake)
                .push_bind(&payload.config)
                .push_bind(&message.request_id)
                .push_bind(&payload.principal)
                .push_bind(payload.metadata.as_deref())
                .push_bind(&payload.origin)
                .push_bind(message.wake);
        },
    );
    let inserted = insert
        .build()
        .execute(&mut *conn)
        .await
        .map_err(|_| StoreError::RequestConflict)?;
    require_count(inserted.rows_affected(), rows.len())?;

    let inserted = query(WRITE_RECEIPTS)
        .bind(&keys)
        .bind(product)
        .execute(&mut *conn)
        .await
        .map_err(|_| StoreError::RequestConflict)?;
    require_count(inserted.rows_affected(), rows.len())?;

    let updated = query(WRITE_REVISIONS)
        .bind(revisions)
        .bind(product)
        .execute(&mut *conn)
        .await
        .map_err(|_| StoreError::RequestConflict)?;
    require_count(updated.rows_affected(), revision_count)?;

    let receipts: Vec<(i64, i64, f64, bool)> = query_as(READ_RECEIPTS)
        .bind(&keys)
        .bind(product)
        .fetch_all(conn)
        .await
        .map_err(|_| StoreError::RequestConflict)?;
    if receipts.len() != rows.len() {
        return Err(StoreError::RequestConflict);
    }
    receipts
        .into_iter()
        .zip(payloads.iter().zip(plan.projections))
        .enumerate()
        .map(|(index, ((ordinal, arrival, received_at, runnable), (payload, projection)))| {
            if ordinal != index as i64 + 1 {
                return Err(StoreError::RequestConflict);
            }
            payload.input.receipt(projection, arrival, received_at, runnable)
        })
        .collect()
}

fn require_count(affected: u64, expected: usize) -> Result<(), StoreError> {
    if affected != expected as u64 {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}
