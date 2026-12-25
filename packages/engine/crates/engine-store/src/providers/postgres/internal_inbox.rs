//! IB-03. Admit an internal message in the producer's session transaction.

use serde_json::Value;
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_postgres::PgConnection;

use crate::store::{
    InboxReceipt, InternalInboxMessage, InternalInboxReceipt, MessageAdmission,
    ReceiptVersions, StoreError,
    journal::canonical_object,
};

use super::{database::query_error, run::Target, wake::read_product_wake_target};

pub(super) async fn require_product_unarchived(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
) -> Result<(), StoreError> {
    let archived: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = $1 AND session_id = $2)",
    )
    .bind(product_id)
    .bind(session_id)
    .fetch_one(connection)
    .await
    .map_err(query_error)?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

pub(super) async fn put_for_product(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    message: &InternalInboxMessage,
) -> Result<InternalInboxReceipt, StoreError> {
    // The producer already owns the session fence. Lock the destination and
    // resolve archive, pending input and replay identity in that same snapshot.
    // A pending source takes precedence even if its receipt is incomplete.
    let input = query(
        "WITH scope AS MATERIALIZED (
             SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = $3 AND session_id = $1) AS archived
         ), destination AS MATERIALIZED (
             SELECT a.parent_agent_id, a.rev FROM view_agent a, scope
             WHERE NOT scope.archived AND a.session_id = $1 AND a.agent_id = $2
               AND a.product_id = $3 AND a.creation_state = 'created' FOR NO KEY UPDATE OF a
         )
         SELECT s.archived, a.rev, a.parent_agent_id, i.arrival, r.received_at, i.kind, i.request_id,
                i.title, i.body, COALESCE(i.requested_wake, i.wake) AS wake, i.config, i.source_principal,
                i.metadata, i.origin,
                i.attachments IS NULL AND NOT i.compaction_intent AND i.into_model_input AS no_extensions,
                j.kind AS consumed_kind, j.consumed_at, j.delivery_digest
         FROM scope s LEFT JOIN destination a ON true
         LEFT JOIN inbox i ON a.rev IS NOT NULL AND i.product_id = $3 AND i.session_id = $1
             AND i.agent_id = $2 AND i.source_key = $4
         LEFT JOIN inbox_receipt r ON r.arrival = i.arrival
         LEFT JOIN run_source_identity j ON a.rev IS NOT NULL AND i.arrival IS NULL
             AND j.product_id = $3 AND j.session_id = $1 AND j.agent_id = $2 AND j.source_key = $4",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .bind(&message.source_key)
    .fetch_one(&mut *connection).await.map_err(query_error)?;
    if input.try_get::<bool, _>("archived").map_err(query_error)? {
        return Err(StoreError::SessionArchived);
    }
    let previous = input.try_get::<Option<i64>, _>("rev").map_err(query_error)?
        .ok_or(StoreError::AgentNotFound)?;
    let parent: Option<&str> = input.try_get("parent_agent_id").map_err(query_error)?;
    message.check_recipient(parent)?;

    let origin =
        serde_json::to_value(&message.origin).map_err(|_| StoreError::InconsistentState)?;
    let origin_json = canonical_object(origin.as_object().ok_or(StoreError::InconsistentState)?);
    let config = message
        .config
        .as_ref()
        .map_or_else(|| "{}".into(), canonical_object);
    let principal = message
        .source_principal
        .as_ref()
        .map_or_else(|| "{}".into(), canonical_object);
    let metadata = message.metadata.as_ref().map(canonical_object);

    if let Some(arrival) = input.try_get::<Option<i64>, _>("arrival").map_err(query_error)? {
        if !input.try_get::<bool, _>("no_extensions").map_err(query_error)?
            || input.try_get::<&str, _>("kind").map_err(query_error)? != message.kind.as_str()
            || input.try_get::<&str, _>("request_id").map_err(query_error)? != message.request_id
            || input.try_get::<&[u8], _>("title").map_err(query_error)? != message.title.as_bytes()
            || input.try_get::<&[u8], _>("body").map_err(query_error)? != message.body.as_bytes()
            || input.try_get::<bool, _>("wake").map_err(query_error)? != message.wake
            || !same_object(input.try_get("config").map_err(query_error)?, Some(&config))?
            || !same_object(input.try_get("source_principal").map_err(query_error)?, Some(&principal))?
            || !same_object(input.try_get("metadata").map_err(query_error)?, metadata.as_deref())?
            || !same_object(input.try_get("origin").map_err(query_error)?, Some(&origin_json))?
        {
            return Err(StoreError::RequestConflict);
        }
        let received_at = receipt_time(input.try_get("received_at").map_err(query_error)?)?;
        return Ok(InternalInboxReceipt::replay(
            product_id.to_owned(),
            MessageAdmission::AlreadyDelivered(InboxReceipt { arrival, received_at }),
        ));
    }
    if let Some(kind) = input.try_get::<Option<&str>, _>("consumed_kind").map_err(query_error)? {
        return message.replay_consumed(
            product_id, &origin, kind,
            input.try_get("delivery_digest").map_err(query_error)?,
            input.try_get("consumed_at").map_err(query_error)?,
        );
    }

    let (arrival, received_at, revision): (i64, f64, i64) = query_as(
        "WITH incoming AS (
            INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, requested_wake,
                               config, request_id, source_principal, metadata, origin, product_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $7, $8, $9, $10, $11, $12, $13) RETURNING arrival
         ), receipt AS (
            INSERT INTO inbox_receipt (arrival, received_at)
            SELECT arrival, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision FROM incoming
            RETURNING arrival, received_at
         ), revised AS (
            UPDATE view_agent SET rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1
            WHERE session_id = $1 AND agent_id = $2 AND product_id = $13 RETURNING rev
         )
         SELECT arrival, received_at, rev FROM receipt CROSS JOIN revised",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&message.source_key)
    .bind(message.kind.as_str())
    .bind(message.title.as_bytes())
    .bind(message.body.as_bytes())
    .bind(message.wake)
    .bind(config)
    .bind(&message.request_id)
    .bind(principal)
    .bind(metadata)
    .bind(origin_json)
    .bind(product_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(query_error)?;
    // SV-10: this delivery changed a subagent's agent-state document (the inbox is
    // part of it), so the parent's revision rises in the same transaction. The
    // `session.created` of a `create_subagent` delivery is written by the caller just
    // before, and is announced by this one raise for the whole transaction.
    if let Some(parent) = parent {
        super::parent_revision::raise(
            connection, product_id, target.session_id, target.agent_id, parent,
        )
        .await?;
    }
    let wake = if message.origin.is_runtime_ended() {
        None
    } else {
        read_product_wake_target(connection, product_id, target.session_id, target.agent_id).await?
    };
    Ok(InternalInboxReceipt {
        product_id: product_id.to_owned(),
        admission: MessageAdmission::Delivered(InboxReceipt {
            arrival,
            received_at,
        }),
        wake,
        projection: Some(ReceiptVersions::new(previous, revision)?),
    })
}

fn receipt_time(received_at: Option<f64>) -> Result<f64, StoreError> {
    received_at
        .filter(|time| time.is_finite() && *time >= 0.0)
        .ok_or(StoreError::InconsistentState)
}

fn same_object(left: Option<&str>, right: Option<&str>) -> Result<bool, StoreError> {
    fn load(value: &str) -> Result<Value, StoreError> {
        serde_json::from_str(value).map_err(|_| StoreError::InconsistentState)
    }
    Ok(left.map(load).transpose()? == right.map(load).transpose()?)
}
