//! O-03 / IB-03: first admissions for a group whose outbox rows and session
//! fences are already locked. A replay or a partial match aborts the group;
//! individual delivery then resolves the exact receipt or conflict.
use sqlx_core::query_as::query_as;
use sqlx_postgres::PgConnection;

use super::super::wake::read_product_wake_targets;
use super::{StoredDelivery, query_error};
use crate::store::{
    InternalInboxMessage, InternalInboxReceipt, StoreError,
    internal_inbox::group::{self, DeliveryInput, LockedHead},
};

pub(super) async fn put(
    conn: &mut PgConnection,
    rows: &[(StoredDelivery, bool)],
    messages: &[InternalInboxMessage],
) -> Result<Vec<InternalInboxReceipt>, StoreError> {
    if rows.len() != messages.len() {
        return Err(StoreError::RequestConflict);
    }
    let Some((first, _)) = rows.first() else {
        return Ok(Vec::new());
    };
    let product = &first.product_id;
    let payloads = group::prepare(
        product,
        rows.iter()
            .zip(messages)
            .map(|((row, _), message)| DeliveryInput {
                product: &row.product_id,
                session: &row.session_id,
                agent: &row.target_agent,
                source: &row.source_agent,
                id: &row.delivery_id,
                kind: &row.kind,
                message,
            }),
    )?;
    let sessions: Vec<_> = payloads.iter().map(|p| p.input.session).collect();
    let agents: Vec<_> = payloads.iter().map(|p| p.input.agent).collect();
    let keys: Vec<_> = messages.iter().map(|m| m.source_key.as_str()).collect();
    // The archive check is part of lock_deliveries. Only lock destinations
    // here; the revision guard below checks each parent again on write.
    let heads: Vec<LockedHead> = query_as(
        "SELECT k.ord, a.rev, a.parent_agent_id, m.rev
         FROM unnest($2::text[], $3::text[], $4::text[]) WITH ORDINALITY k(sid, aid, source, ord)
         JOIN view_agent a ON a.product_id = $1 AND a.session_id = k.sid AND a.agent_id = k.aid
              AND a.creation_state = 'created'
         LEFT JOIN view_agent m ON m.product_id = a.product_id AND m.session_id = k.sid
              AND m.agent_id = a.parent_agent_id AND m.parent_agent_id IS NULL AND m.creation_state = 'created'
         WHERE NOT EXISTS (SELECT 1 FROM inbox WHERE product_id = $1 AND session_id = k.sid
              AND agent_id = k.aid AND source_key = k.source)
           AND NOT EXISTS (SELECT 1 FROM run_source_identity WHERE product_id = $1 AND session_id = k.sid
              AND agent_id = k.aid AND source_key = k.source)
         ORDER BY k.ord FOR NO KEY UPDATE OF a",
    ).bind(product).bind(&sessions).bind(&agents).bind(&keys)
        .fetch_all(&mut *conn).await.map_err(query_error)?;
    let plan = group::plan(&payloads, &heads)?;
    let changes = &plan.changes;
    // A session occurs once. Its main and child patches have different keys,
    // and a missing patch or receipt invalidates the whole transaction.
    let receipts: Vec<(String, String, i64, f64, i64)> = query_as(
        "WITH incoming AS (
           INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                              requested_wake, config, request_id, source_principal, metadata, origin)
           SELECT $1, sid, aid, source, kind, title, body, wake, wake, config, request, principal, metadata, origin
           FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::bytea[], $7::bytea[],
                       $8::boolean[], $9::text[], $10::text[], $11::text[], $12::text[], $13::text[])
                WITH ORDINALITY k(sid, aid, source, kind, title, body, wake, config, request, principal, metadata, origin, ord)
           ORDER BY ord RETURNING session_id, agent_id, arrival
         ), receipts AS (
           INSERT INTO inbox_receipt (arrival, received_at)
           SELECT arrival, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision FROM incoming
           RETURNING arrival, received_at
         ), revised AS (
           UPDATE view_agent a SET rev = v.committed,
               agent_rev = CASE WHEN v.changed THEN v.committed ELSE a.agent_rev END,
               inbox_rev = CASE WHEN v.changed THEN v.committed ELSE a.inbox_rev END,
               subagent_change_rev = COALESCE(v.directory, a.subagent_change_rev)
           FROM unnest($14::text[], $15::text[], $16::text[], $17::bigint[], $18::bigint[], $19::boolean[], $20::bigint[])
                v(sid, aid, parent, previous, committed, changed, directory)
           WHERE a.product_id = $1 AND a.session_id = ANY($2) AND a.session_id = v.sid AND a.agent_id = v.aid
             AND a.creation_state = 'created' AND a.rev = v.previous AND a.parent_agent_id IS NOT DISTINCT FROM v.parent
           RETURNING 1
         ) SELECT i.session_id, i.agent_id, i.arrival, r.received_at, (SELECT count(*) FROM revised)
           FROM incoming i JOIN receipts r USING (arrival) JOIN unnest($2::text[]) WITH ORDINALITY k(sid, ord)
               ON k.sid = i.session_id ORDER BY k.ord",
    ).bind(product).bind(&sessions).bind(&agents).bind(&keys)
        .bind(messages.iter().map(|m| m.kind.as_str()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.title.as_bytes()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.body.as_bytes()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.wake).collect::<Vec<_>>())
        .bind(payloads.iter().map(|p| p.config.as_str()).collect::<Vec<_>>())
        .bind(messages.iter().map(|m| m.request_id.as_str()).collect::<Vec<_>>())
        .bind(payloads.iter().map(|p| p.principal.as_str()).collect::<Vec<_>>())
        .bind(payloads.iter().map(|p| p.metadata.as_deref()).collect::<Vec<_>>())
        .bind(payloads.iter().map(|p| p.origin.as_str()).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.session).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.agent).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.parent).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.version.previous).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.version.committed).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.inbox_changed).collect::<Vec<_>>())
        .bind(changes.iter().map(|r| r.directory_rev).collect::<Vec<_>>())
        .fetch_all(&mut *conn).await.map_err(query_error)?;
    if receipts.len() != rows.len() {
        return Err(StoreError::RequestConflict);
    }
    // Wake predicates must see the new inbox rows, not the data-modifying
    // statement's original snapshot. Reuse the Store's ordinary point reads.
    let wakes = read_product_wake_targets(
        conn,
        vec![product.clone(); rows.len()],
        sessions.into_iter().map(str::to_owned).collect(),
        agents.into_iter().map(str::to_owned).collect(),
    )
    .await?;
    receipts
        .into_iter()
        .zip(payloads.iter().zip(plan.projections))
        .map(
            |((session, agent, arrival, time, changed), (payload, projection))| {
                if session != payload.input.session
                    || agent != payload.input.agent
                    || changed != changes.len() as i64
                {
                    return Err(StoreError::RequestConflict);
                }
                let runnable = wakes.iter().any(|w| {
                    w.product_id == *product && w.session_id == session && w.agent_id == agent
                });
                payload.input.receipt(projection, arrival, time, runnable)
            },
        )
        .collect()
}
