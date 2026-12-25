//! Transaction-only SQLite inbox admission for trusted internal producers.

use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::store::{
    InboxReceipt, InternalInboxMessage, InternalInboxReceipt, MessageAdmission,
    ReceiptVersions, StoreError, WakeTarget,
    journal::canonical_object,
};

use super::{database::require_product_unarchived, run::Target, wake::wake_target_predicate};

/// IB-03. The enclosing transaction owns the effect and any producer-side
/// acknowledgement/deletion. This helper never takes a lease or commits.
pub(in crate::providers::sqlite) fn put(
    tx: &Transaction<'_>,
    target: Target<'_>,
    expected_product: Option<&str>,
    message: &InternalInboxMessage,
) -> Result<InternalInboxReceipt, StoreError> {
    let (creation_state, parent, previous, product_id): (String, Option<String>, i64, String) = tx.prepare_cached(
        "SELECT creation_state, parent_agent_id, rev, product_id FROM view_agent
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = coalesce(?3, product_id)",
    )?.query_row(params![target.session_id, target.agent_id, expected_product], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    }).optional()?.ok_or(StoreError::AgentNotFound)?;
    require_product_unarchived(tx, &product_id, target.session_id)?;
    if creation_state != "created" {
        return Err(StoreError::AgentNotFound);
    }
    message.check_recipient(parent.as_deref())?;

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
    let scope = params![target.session_id, target.agent_id, message.source_key, product_id];
    let pending = tx.prepare_cached(
        "SELECT i.arrival, i.received_at, i.kind, i.request_id, i.title, i.body,
                coalesce(i.requested_wake, i.wake), i.config, i.source_principal, i.metadata, i.origin,
                i.attachments IS NULL AND i.compaction_intent = 0 AND i.into_model_input = 1
         FROM inbox AS i
         WHERE i.session_id = ?1 AND i.agent_id = ?2 AND i.source_key = ?3 AND i.product_id = ?4",
    )?.query_row(scope, |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?, row.get::<_, String>(2)?,
            row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?,
            row.get::<_, bool>(6)?, row.get::<_, String>(7)?, row.get::<_, String>(8)?,
            row.get::<_, Option<String>>(9)?, row.get::<_, Option<String>>(10)?, row.get::<_, bool>(11)?))
    }).optional()?;
    if let Some((
        arrival,
        received_at,
        kind,
        request_id,
        title,
        body,
        wake,
        stored_config,
        stored_principal,
        stored_metadata,
        stored_origin,
        no_extensions,
    )) = pending
    {
        if !no_extensions
            || kind != message.kind.as_str()
            || request_id != message.request_id
            || title != message.title
            || body != message.body
            || wake != message.wake
            || !same_object(Some(&stored_config), Some(&config))?
            || !same_object(Some(&stored_principal), Some(&principal))?
            || !same_object(stored_metadata.as_deref(), metadata.as_deref())?
            || !same_object(stored_origin.as_deref(), Some(&origin_json))?
        {
            return Err(StoreError::RequestConflict);
        }
        return Ok(InternalInboxReceipt::replay(
            product_id,
            MessageAdmission::AlreadyDelivered(InboxReceipt {
                arrival,
                received_at,
            }),
        ));
    }

    let consumed = tx
        .prepare_cached(
            "SELECT kind, consumed_at, delivery_digest FROM run_source_identity
         WHERE session_id = ?1 AND agent_id = ?2 AND source_key = ?3 AND product_id = ?4",
        )?
        .query_row(scope, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<f64>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .optional()?;
    if let Some((kind, consumed_at, original)) = consumed {
        return message.replay_consumed(&product_id, &origin, &kind, original.as_deref(), consumed_at);
    }

    let (arrival, received_at) = tx
        .prepare_cached(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config,
                            request_id, source_principal, metadata, origin, product_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         RETURNING arrival, received_at",
        )?
        .query_row(
            params![
                target.session_id,
                target.agent_id,
                message.source_key,
                message.kind.as_str(),
                message.title,
                message.body,
                message.wake,
                config,
                message.request_id,
                principal,
                metadata,
                origin_json,
                product_id,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
    let (revision, waking_product): (i64, Option<String>) = tx
        .prepare_cached(concat!(
            "UPDATE view_agent SET rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?4
         RETURNING rev, CASE WHEN ?3 AND ",
            wake_target_predicate!(),
            " THEN product_id END",
        ))?
        .query_row(
            params![
                target.session_id,
                target.agent_id,
                !message.origin.is_runtime_ended(),
                product_id,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
    // SV-10: this delivery changed a subagent's agent-state document (the inbox is
    // part of it), so the parent's revision rises in the same transaction. The
    // `session.created` of a `create_subagent` delivery is written just above by its
    // caller and is announced by this same raise, once for the whole transaction.
    if let Some(parent) = parent.as_deref() {
        super::parent_revision::raise(tx, &product_id, target.session_id, target.agent_id, parent)?;
    }
    Ok(InternalInboxReceipt {
        product_id,
        admission: MessageAdmission::Delivered(InboxReceipt {
            arrival,
            received_at,
        }),
        wake: waking_product.map(|product_id| WakeTarget {
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            product_id,
        }),
        projection: Some(ReceiptVersions::new(previous, revision)?),
    })
}

fn same_object(left: Option<&str>, right: Option<&str>) -> Result<bool, StoreError> {
    fn load(value: &str) -> Result<Value, StoreError> {
        serde_json::from_str(value).map_err(|_| StoreError::InconsistentState)
    }
    Ok(left.map(load).transpose()? == right.map(load).transpose()?)
}
