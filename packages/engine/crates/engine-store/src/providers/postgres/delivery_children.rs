//! Batch materialization of newly accepted child identities.
//!
//! The delivery group already holds each outbox row under the target session
//! fence.  Keep the child-creation decision in the Store plan, but let
//! PostgreSQL lock all new placeholders, allocate session sequence positions,
//! and materialize their creation facts in two statements instead of doing the
//! same two statements once per delivery.

use std::collections::BTreeMap;

use serde_json::{Map, Value};
use sqlx_core::query_as::query_as;
use sqlx_postgres::PgConnection;

use crate::store::{
    StoreError,
    delivery::{ChildDispatch, child_agent_id_for},
    journal::{JOURNAL_FORMAT_VERSION, canonical_object},
};

use super::super::{database::query_error, delivery::StoredDelivery};

pub(super) struct Creation<'a> {
    row: &'a StoredDelivery,
    dispatch: ChildDispatch,
    call: String,
    metadata: String,
    principal: Option<String>,
    content: String,
    digest: String,
}

impl<'a> Creation<'a> {
    pub(super) fn new(
        row: &'a StoredDelivery,
        dispatch: ChildDispatch,
        call: String,
        principal: Option<&Map<String, Value>>,
    ) -> Result<Self, StoreError> {
        if child_agent_id_for(&row.session_id, &call)? != row.target_agent {
            return Err(StoreError::RequestConflict);
        }
        let fact = dispatch.creation_fact(&row.product_id, &row.source_agent, &call, principal)?;
        Ok(Self {
            row,
            dispatch,
            call,
            metadata: fact.metadata_json(),
            principal: principal.map(canonical_object),
            content: fact.content,
            digest: fact.digest,
        })
    }
}

pub(super) async fn create(
    connection: &mut PgConnection,
    creates: &[Creation<'_>],
) -> Result<(), StoreError> {
    let Some(first) = creates.first() else {
        return Ok(());
    };
    let product = &first.row.product_id;
    if creates
        .iter()
        .any(|create| create.row.product_id != *product)
    {
        return Err(StoreError::InconsistentState);
    }

    // The group is allowed to contain more than one child in one session. The
    // first statement locks every main/child pair and returns the same
    // pre-allocation head for each pair in that session.
    let locked: Vec<(i64, i64, Option<Vec<u8>>)> = query_as(
        "WITH requested AS MATERIALIZED (
             SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
                 WITH ORDINALITY AS r(session_id, child_id, parent_id, parent_call, definition_name, pos)
         )
         SELECT r.pos, main.journal_head, child.task_title
           FROM requested r
           JOIN view_agent main
             ON main.product_id = $6 AND main.session_id = r.session_id
            AND main.agent_id = r.parent_id AND main.parent_agent_id IS NULL
            AND main.creation_state = 'created' AND main.journal_head > 0
           JOIN view_agent child
             ON child.product_id = main.product_id AND child.session_id = r.session_id
            AND child.agent_id = r.child_id AND child.parent_agent_id = main.agent_id
            AND child.creation_state = 'dispatched'
            AND child.parent_call_id = r.parent_call
            AND child.definition_name = r.definition_name
          ORDER BY r.pos
          FOR UPDATE OF main, child",
    )
    .bind(creates.iter().map(|create| create.row.session_id.as_str()).collect::<Vec<_>>())
    .bind(creates.iter().map(|create| create.row.target_agent.as_str()).collect::<Vec<_>>())
    .bind(creates.iter().map(|create| create.row.source_agent.as_str()).collect::<Vec<_>>())
    .bind(creates.iter().map(|create| create.call.as_str()).collect::<Vec<_>>())
    .bind(creates.iter().map(|create| create.dispatch.definition_name.as_str()).collect::<Vec<_>>())
    .bind(product.as_str())
    .fetch_all(&mut *connection)
    .await
    .map_err(query_error)?;
    if locked.len() != creates.len() {
        // The group caller rolls back and retries each member in isolation.
        // That path preserves the exact created-replay and missing-placeholder
        // errors of the original implementation.
        return Err(StoreError::RequestConflict);
    }

    let mut allocations = Vec::with_capacity(creates.len());
    let mut heads = BTreeMap::<(String, String), (i64, i64)>::new();
    for (index, row) in locked.into_iter().enumerate() {
        let (position, head, title) = row;
        if position != index as i64 + 1 {
            return Err(StoreError::RequestConflict);
        }
        let expected_title = creates[index].dispatch.title.as_deref();
        let actual_title = title
            .map(String::from_utf8)
            .transpose()
            .map_err(|_| StoreError::InconsistentState)?;
        if actual_title.as_deref() != expected_title {
            return Err(StoreError::RequestConflict);
        }
        let key = (
            creates[index].row.session_id.clone(),
            creates[index].row.source_agent.clone(),
        );
        let entry = heads.entry(key).or_insert((head, head));
        if entry.0 != head {
            return Err(StoreError::InconsistentState);
        }
        entry.1 = entry
            .1
            .checked_add(1)
            .ok_or(StoreError::InconsistentState)?;
        allocations.push(entry.1);
    }

    let main_updates: Vec<_> = heads
        .into_iter()
        .map(|((session_id, agent_id), (previous, next))| (session_id, agent_id, previous, next))
        .collect();
    let mut context_session = Vec::new();
    let mut context_agent = Vec::new();
    let mut context_seq = Vec::new();
    let mut context_idx = Vec::new();
    let mut context_message = Vec::new();
    for (create, seq) in creates.iter().zip(&allocations) {
        for (index, message) in create.dispatch.background.iter().enumerate() {
            context_session.push(create.row.session_id.clone());
            context_agent.push(create.row.target_agent.clone());
            context_seq.push(*seq);
            context_idx.push(i64::try_from(index).map_err(|_| StoreError::AtCapacity)?);
            context_message.push(message.to_string());
        }
    }

    let (moved, recorded, projected, background): (i64, i64, i64, i64) = query_as(
        "WITH clock AS MATERIALIZED (
             SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
         ), creations AS MATERIALIZED (
             SELECT * FROM unnest(
                 $2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[],
                 $7::text[], $8::text[], $9::text[], $10::text[], $11::text[]
             ) WITH ORDINALITY AS r(
                 session_id, agent_id, parent_agent_id, parent_call_id, seq,
                 delivery_id, content, digest, metadata, source_principal, pos
             )
         ), main_updates AS MATERIALIZED (
             SELECT * FROM unnest($12::text[], $13::text[], $14::bigint[], $15::bigint[])
                 AS m(session_id, agent_id, previous_head, next_head)
         ), moved AS (
             UPDATE view_agent AS main
                SET journal_head = m.next_head
               FROM main_updates m
              WHERE main.product_id = $1 AND main.session_id = m.session_id
                AND main.agent_id = m.agent_id AND main.parent_agent_id IS NULL
                AND main.creation_state = 'created' AND main.journal_head = m.previous_head
             RETURNING m.session_id, m.agent_id
         ), recorded AS (
             INSERT INTO journal (
                 product_id, session_id, agent_id, seq, type, source_key, occurred_at,
                 format_version, content, content_digest
             )
             SELECT $1, c.session_id, c.agent_id, c.seq, 'session.created', c.delivery_id,
                    clock.now, $21, c.content, c.digest
               FROM creations c
               JOIN moved m ON m.session_id = c.session_id AND m.agent_id = c.parent_agent_id
              CROSS JOIN clock
             RETURNING session_id, agent_id, seq, source_key
         ), projected AS (
             UPDATE view_agent AS child
                SET creation_state = 'created', metadata = c.metadata,
                    source_principal = c.source_principal,
                    dispatch_run = jsonb_build_object(
                        'parent_call_id', c.parent_call_id,
                        'trigger_request_id', c.delivery_id,
                        'run_id', NULL, 'outcome', NULL,
                        'started_at', NULL, 'finished_at', NULL
                    ),
                    folded_through = c.seq, rev = 1, agent_rev = 1
               FROM creations c
               JOIN recorded j ON j.session_id = c.session_id
                            AND j.agent_id = c.agent_id
                            AND j.seq = c.seq
                            AND j.source_key = c.delivery_id
              WHERE child.product_id = $1 AND child.session_id = c.session_id
                AND child.agent_id = c.agent_id AND child.parent_agent_id = c.parent_agent_id
                AND child.creation_state = 'dispatched'
             RETURNING child.agent_id
         ), background AS (
             INSERT INTO view_context (
                 product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message
             )
             SELECT $1, context.session_id, context.agent_id, context.seq, context.idx,
                    'ctx:' || context.seq || ':' || context.idx,
                    context.seq, context.message
               FROM unnest(
                   $16::text[], $17::text[], $18::bigint[], $19::bigint[], $20::text[]
               ) AS context(session_id, agent_id, seq, idx, message)
             RETURNING agent_id
         )
         SELECT
             (SELECT count(*) FROM moved),
             (SELECT count(*) FROM recorded),
             (SELECT count(*) FROM projected),
             (SELECT count(*) FROM background)",
    )
    .bind(product.as_str())
    .bind(
        creates
            .iter()
            .map(|create| create.row.session_id.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.row.target_agent.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.row.source_agent.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.call.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(&allocations)
    .bind(
        creates
            .iter()
            .map(|create| create.row.delivery_id.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.content.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.digest.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.metadata.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        creates
            .iter()
            .map(|create| create.principal.as_deref())
            .collect::<Vec<_>>(),
    )
    .bind(
        main_updates
            .iter()
            .map(|update| update.0.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        main_updates
            .iter()
            .map(|update| update.1.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        main_updates
            .iter()
            .map(|update| update.2)
            .collect::<Vec<_>>(),
    )
    .bind(
        main_updates
            .iter()
            .map(|update| update.3)
            .collect::<Vec<_>>(),
    )
    .bind(&context_session)
    .bind(&context_agent)
    .bind(&context_seq)
    .bind(&context_idx)
    .bind(&context_message)
    .bind(JOURNAL_FORMAT_VERSION)
    .fetch_one(&mut *connection)
    .await
    .map_err(query_error)?;

    if moved != main_updates.len() as i64
        || recorded != creates.len() as i64
        || projected != creates.len() as i64
        || background != context_message.len() as i64
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}
