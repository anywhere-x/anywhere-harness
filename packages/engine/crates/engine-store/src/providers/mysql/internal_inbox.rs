//! Transaction-only admission for trusted inbox producers.

use serde_json::Value;
use sqlx_core::{error::Error as SqlxError, executor::Executor, query::query, query_scalar::query_scalar, raw_sql::raw_sql, row::Row};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    InboxReceipt, InternalInboxMessage, InternalInboxReceipt, MessageAdmission,
    ReceiptVersions, StoreError, journal::canonical_object,
};

use super::{
    admission::write_product_inbox_revision,
    database::{backend, db_now},
    run_facts::journal_source_matches,
    run_state::Target,
    wake::find_product_target,
};

pub(super) async fn require_product_unarchived(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
) -> Result<(), StoreError> {
    let archived: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?)",
    )
    .bind(product_id)
    .bind(session_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

/// The caller holds the session write fence. Its transaction owns the receipt
/// and the producer's acknowledgement.
pub(super) async fn put_for_product(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    message: &InternalInboxMessage,
) -> Result<InternalInboxReceipt, StoreError> {
    let origin = serde_json::to_value(&message.origin);
    let origin_json = origin.as_ref().ok().and_then(Value::as_object).map(canonical_object);
    let config = message.config.as_ref().map_or_else(|| "{}".into(), canonical_object);
    let principal = message.source_principal.as_ref().map_or_else(|| "{}".into(), canonical_object);
    let metadata = message.metadata.as_ref().map(canonical_object);
    // The caller already locked the main row. Lock only the created destination
    // here and read the parent's revision from the held session fence.
    // An archive hit skips the agent lock. A pending hit takes precedence over
    // every consumed identity, including a conflict or an incomplete receipt.
    let preflight = query(concat!(
        "SELECT /*+ JOIN_FIXED_ORDER() */ archived.present IS NOT NULL AS archived,
                a.parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id, a.rev,
                m.rev AS parent_rev,
                i.arrival, r.received_at,
                (i.kind = ? AND CAST(i.request_id AS BINARY) = CAST(? AS BINARY)
                AND CAST(i.title AS BINARY) = CAST(? AS BINARY)
                AND CAST(i.body AS BINARY) = CAST(? AS BINARY)
                AND COALESCE(i.requested_wake, i.wake) = ?
                AND CAST(i.config AS BINARY) = CAST(? AS BINARY)
                AND CAST(i.source_principal AS BINARY) = CAST(? AS BINARY)
                AND (CAST(i.metadata AS BINARY) <=> CAST(? AS BINARY))
                AND CAST(i.origin AS BINARY) = CAST(? AS BINARY)
                AND i.attachments IS NULL AND NOT i.compaction_intent AND i.into_model_input) IS TRUE AS pending_matches,
                j.kind COLLATE utf8mb4_0900_ai_ci AS consumed_kind, j.consumed_at,
                CONVERT(j.delivery_digest USING utf8mb4) COLLATE utf8mb4_0900_ai_ci AS delivery_digest
         FROM (SELECT CAST(? AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS product_id,
                      CAST(? AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS session_id,
                      CAST(? AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS agent_id,
                      CAST(? AS BINARY) AS source_key) AS scope
         LEFT JOIN LATERAL (
             SELECT 1 AS present FROM archive_block
             WHERE product_id = scope.product_id AND session_id = scope.session_id LIMIT 1
         ) AS archived ON TRUE
         LEFT JOIN view_agent AS a ON archived.present IS NULL
              AND a.product_id = scope.product_id AND a.session_id = scope.session_id
              AND a.agent_id = scope.agent_id AND a.creation_state = 'created'
         LEFT JOIN view_agent AS m ON m.product_id = a.product_id AND m.main_session_id = a.session_id
              AND m.agent_id = a.parent_agent_id AND m.creation_state = 'created'
         LEFT JOIN inbox AS i FORCE INDEX (inbox_source)
              ON i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id AND ",
        journal_source_matches!(i, "scope.source_key"),
        " LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
         LEFT JOIN run_source_identity AS j FORCE INDEX (run_source_identity_key)
              ON i.arrival IS NULL AND j.product_id = a.product_id AND j.session_id = a.session_id
              AND j.agent_id = a.agent_id AND ",
        journal_source_matches!(j, "scope.source_key"),
        " FOR UPDATE OF a",
    ))
    .bind(message.kind.as_str())
    .bind(&message.request_id)
    .bind(&message.title)
    .bind(&message.body)
    .bind(message.wake)
    .bind(&config)
    .bind(&principal)
    .bind(metadata.as_deref())
    .bind(origin_json.as_deref())
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&message.source_key)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if preflight.try_get::<bool, _>("archived").map_err(backend)? {
        return Err(StoreError::SessionArchived);
    }
    let previous = preflight.try_get::<Option<i64>, _>("rev").map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    let parent: Option<String> = preflight.try_get("parent_agent_id").map_err(backend)?;
    message.check_recipient(parent.as_deref())?;
    let origin = origin.map_err(|_| StoreError::InconsistentState)?;
    let origin_json = origin_json.ok_or(StoreError::InconsistentState)?;

    if let Some(arrival) = preflight.try_get::<Option<i64>, _>("arrival").map_err(backend)? {
        if !preflight.try_get::<bool, _>("pending_matches").map_err(backend)? {
            return Err(StoreError::RequestConflict);
        }
        let received_at = preflight.try_get::<Option<f64>, _>("received_at").map_err(backend)?
            .ok_or(StoreError::InconsistentState)?;
        return Ok(InternalInboxReceipt::replay(product_id.to_owned(), MessageAdmission::AlreadyDelivered(InboxReceipt {
            arrival,
            received_at,
        })));
    }

    if let Some(kind) = preflight.try_get::<Option<&str>, _>("consumed_kind").map_err(backend)? {
        let declaration: Option<&str> = preflight.try_get("delivery_digest").map_err(backend)?;
        return message.replay_consumed(
            product_id, &origin, kind, declaration, preflight.try_get("consumed_at").map_err(backend)?,
        );
    }

    let inserted = query(
        "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config,
                            request_id, source_principal, metadata, origin, requested_wake)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&message.source_key)
    .bind(message.kind.as_str())
    .bind(&message.title)
    .bind(&message.body)
    .bind(message.wake)
    .bind(&config)
    .bind(&message.request_id)
    .bind(&principal)
    .bind(metadata.as_deref())
    .bind(&origin_json)
    .bind(message.wake)
    .execute(&mut *conn)
    .await
    .map_err(identity_insert_error)?;
    let receipt = record_receipt(conn, inserted.last_insert_id()).await?;
    let projection = if let Some(parent) = parent.as_deref() {
        let parent_previous = preflight.try_get::<Option<i64>, _>("parent_rev").map_err(backend)?
            .ok_or(StoreError::InconsistentState)?;
        let parent_next = parent_previous.checked_add(1).filter(|next| *next > 0)
            .ok_or(StoreError::InconsistentState)?;
        let committed = previous.checked_add(1).ok_or(StoreError::InconsistentState)?;
        let projection = ReceiptVersions::new(previous, committed)?;
        // SV-10: a new inbox row advances the child's documents and the parent's
        // directory in the same transaction, including the child's first task.
        // Bind the same parent version to both rows so assignment order is irrelevant.
        let updated = query(
            "UPDATE view_agent AS m JOIN view_agent AS c
               ON c.product_id = m.product_id AND c.session_id = m.session_id AND c.parent_agent_id = m.agent_id
             SET m.rev = ?, c.subagent_change_rev = ?, c.rev = ?, c.agent_rev = ?, c.inbox_rev = ?
             WHERE m.product_id = ? AND m.main_session_id = ? AND m.agent_id = ?
               AND m.creation_state = 'created' AND m.rev = ?
               AND c.agent_id = ? AND c.creation_state = 'created' AND c.rev = ?",
        )
        .bind(parent_next).bind(parent_next).bind(committed).bind(committed).bind(committed)
        .bind(product_id).bind(target.session_id).bind(parent).bind(parent_previous)
        .bind(target.agent_id).bind(previous)
        .execute(&mut *conn).await.map_err(backend)?;
        if updated.rows_affected() != 2 {
            return Err(StoreError::InconsistentState);
        }
        projection
    } else {
        write_product_inbox_revision(conn, product_id, target.session_id, target.agent_id, previous).await?
    };
    let wake = if message.origin.is_runtime_ended() {
        None
    } else {
        find_product_target(conn, product_id, target.session_id, target.agent_id).await?
    };
    Ok(InternalInboxReceipt {
        product_id: product_id.to_owned(),
        admission: MessageAdmission::Delivered(receipt),
        wake,
        projection: Some(projection),
    })
}

pub(super) fn identity_insert_error(error: SqlxError) -> StoreError {
    if let SqlxError::Database(problem) = &error
        && problem.is_unique_violation()
    {
        StoreError::RequestConflict
    } else {
        backend(error)
    }
}

/// Record the database timestamp using this checkout's inbox insert id.
async fn record_receipt(
    conn: &mut MySqlConnection,
    last_insert_id: u64,
) -> Result<InboxReceipt, StoreError> {
    let arrival = i64::try_from(last_insert_id).ok().filter(|id| *id > 0)
        .ok_or(StoreError::InconsistentState)?;
    let rows = conn.fetch_all(raw_sql(concat!(
        "INSERT INTO inbox_receipt (arrival, received_at) VALUES (LAST_INSERT_ID(), ",
        db_now!(),
        "); SELECT arrival, received_at FROM inbox_receipt WHERE arrival = LAST_INSERT_ID()",
    ))).await.map_err(backend)?;
    let [row] = rows.as_slice() else {
        return Err(StoreError::InconsistentState);
    };
    if row.try_get::<i64, _>("arrival").map_err(backend)? != arrival {
        return Err(StoreError::InconsistentState);
    }
    Ok(InboxReceipt { arrival, received_at: row.try_get("received_at").map_err(backend)? })
}
