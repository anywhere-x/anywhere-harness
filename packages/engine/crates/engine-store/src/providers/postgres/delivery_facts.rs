//! Source Journal acceptance and target effects under the session write lock.

use serde_json::{Map, Value};
use sqlx_core::{query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    DeliveryEffect, StopInitiator, StoreError, ToolDeliveryAction,
    delivery::{
        AcceptedDelivery, ChildDispatch, ChildDispatchPlan, ChildDispatchSource,
        PreparedToolDelivery, StopSubagentBy, check_child_reservations, plan_child_dispatch,
        validate_child_dispatch_group,
        StoppedDelivery, delivery_id_for,
    },
    journal::{JOURNAL_FORMAT_VERSION, canonical_object, creation_identity_digest},
};

#[path = "delivery_children.rs"]
mod children;

use super::{
    database::query_error,
    delivery::{StoredDelivery, insert},
    internal_inbox,
    run::Target,
    stop::close_delivered_run,
};

pub(super) async fn record_dispatch(
    connection: &mut PgConnection,
    source: Target<'_>,
    product_id: &str,
    seq: u64,
    revision: i64,
    dispatch: &PreparedToolDelivery,
    child: Option<(ChildDispatchSource<'_>, Option<&mut Vec<ChildDispatchPlan>>)>,
) -> Result<(), StoreError> {
    if let Some((locked, pending)) = child {
        let plan = plan_child_dispatch(locked, seq, revision, dispatch)?;
        if let Some(pending) = pending {
            pending.push(plan);
            return Ok(());
        }
        return write_child_dispatches(connection, &[plan]).await;
    }
    let (parent, principal): (Option<String>, Option<String>) = query_as(
        "SELECT parent_agent_id, source_principal FROM view_agent
         WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND creation_state = 'created'",
    )
    .bind(source.session_id)
    .bind(source.agent_id)
    .bind(product_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(query_error)?;
    if let Some(raw) = &principal {
        let _: Map<String, Value> =
            serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    }
    let (target, action) = match &dispatch.action {
        ToolDeliveryAction::CreateSubagent(_) => return Err(StoreError::InconsistentState),
        ToolDeliveryAction::Resume(resume) => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            require_child(connection, source, product_id, &resume.child_agent_id).await?;
            (
                &*resume.child_agent_id,
                AcceptedDelivery::Resume(resume.clone()),
            )
        }
        ToolDeliveryAction::SubagentMessage(progress) => (
            parent.as_deref().ok_or(StoreError::Forbidden)?,
            AcceptedDelivery::SubagentMessage(progress.clone()),
        ),
        ToolDeliveryAction::StopSubagent { child_agent_id } => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            let hint_run_id = require_child(connection, source, product_id, child_agent_id).await?;
            (
                &**child_agent_id,
                AcceptedDelivery::StopSubagent {
                    stopped_by: StopSubagentBy::Parent,
                    run_id: None,
                    hint_run_id,
                },
            )
        }
    };
    let id = delivery_id_for(source.session_id, source.agent_id, seq, action.kind());
    insert(
        connection,
        product_id,
        &id,
        source.session_id,
        source.agent_id,
        target,
        &action,
        principal.as_deref(),
    )
    .await
}

pub(super) async fn write_child_dispatches(
    connection: &mut PgConnection,
    plans: &[ChildDispatchPlan],
) -> Result<(), StoreError> {
    if plans.is_empty() {
        return Ok(());
    }
    validate_child_dispatch_group(plans)?;
    let mut child_insert = QueryBuilder::<Postgres>::new(
        "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, parent_call_id,
            definition_name, agent_name, task_title, creation_state, status, folded_through, rev,
            agent_rev, inbox_rev, subagent_change_rev) ",
    );
    child_insert.push_values(plans, |mut row, plan| {
        let child = &plan.child;
        row.push_bind(child.product_id.as_str())
            .push_bind(child.session_id.as_str())
            .push_bind(child.agent_id.as_str())
            .push_bind(child.parent_agent_id.as_str())
            .push_bind(child.parent_call_id.as_str())
            .push_bind(child.definition_name.as_str())
            .push_bind(child.agent_name.as_deref())
            .push_bind(child.task_title.as_deref().map(str::as_bytes))
            .push_bind(child.creation_state)
            .push_bind(child.status)
            .push("0, 0, 0, 0")
            .push_bind(child.subagent_change_rev);
    });
    child_insert.push(" ON CONFLICT (product_id, session_id, agent_id) DO NOTHING");
    let inserted = child_insert.build().execute(&mut *connection).await.map_err(query_error)?;
    check_child_reservations(plans.len(), inserted.rows_affected())?;

    let rows = plans.iter().map(|plan| &plan.outbox).collect::<Vec<_>>();
    super::delivery::insert_planned(connection, &rows).await
}


async fn require_child(
    connection: &mut PgConnection,
    source: Target<'_>,
    product_id: &str,
    child: &str,
) -> Result<Option<String>, StoreError> {
    query_scalar(
        "SELECT CASE WHEN status = 'running' THEN run_id END FROM view_agent
         WHERE session_id = $1 AND agent_id = $2 AND parent_agent_id = $3 AND product_id = $4",
    )
    .bind(source.session_id).bind(child).bind(source.agent_id).bind(product_id)
    .fetch_optional(connection).await.map_err(query_error)?
    .ok_or(StoreError::AgentNotFound)
}

pub(super) async fn apply(
    connection: &mut PgConnection,
    row: &StoredDelivery,
    holder: &str,
    partial: Option<&crate::store::StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<DeliveryEffect, StoreError> {
    let target = Target {
        session_id: &row.session_id,
        agent_id: &row.target_agent,
    };
    let action = row.action()?;
    let (inbox, stopped_run) = match &action {
        AcceptedDelivery::StopSubagent { stopped_by, run_id, .. } => (
            None,
            apply_stop(
                connection,
                target,
                &row.product_id,
                &row.delivery_id,
                *stopped_by,
                run_id.as_deref(),
                holder,
                partial,
                masks,
            )
            .await?,
        ),
        _ => {
            let message = prepare_input(connection, row, &action).await?;
            (
                Some(internal_inbox::put_for_product(connection, target, &row.product_id, &message).await?),
                None,
            )
        }
    };
    Ok(DeliveryEffect::Applied {
        session_id: row.session_id.clone(),
        agent_id: row.target_agent.clone(),
        inbox,
        stopped_run,
    })
}

pub(super) async fn prepare_input(
    conn: &mut PgConnection,
    row: &StoredDelivery,
    action: &AcceptedDelivery,
) -> Result<crate::store::InternalInboxMessage, StoreError> {
    let principal = row.principal()?;
    if let AcceptedDelivery::CreateSubagent { dispatch, parent_call_id } = action {
        let target = Target { session_id: &row.session_id, agent_id: &row.target_agent };
        create_child(conn, target, row, dispatch, parent_call_id, principal.as_ref()).await?;
    }
    prepare_message(row, action)
}

pub(super) async fn create_children(
    conn: &mut PgConnection,
    rows: &[&StoredDelivery],
) -> Result<(), StoreError> {
    let mut creates = Vec::new();
    for row in rows {
        let action = row.action()?;
        if let AcceptedDelivery::CreateSubagent { dispatch, parent_call_id } = action {
            creates.push(children::Creation::new(
                row, *dispatch, parent_call_id, row.principal()?.as_ref(),
            )?);
        }
    }
    children::create(conn, &creates).await
}

pub(super) fn prepare_message(
    row: &StoredDelivery,
    action: &AcceptedDelivery,
) -> Result<crate::store::InternalInboxMessage, StoreError> {
    action
        .message(&row.delivery_id, &row.source_agent, row.principal()?)
        .ok_or(StoreError::InconsistentState)
}

async fn create_child(
    connection: &mut PgConnection,
    target: Target<'_>,
    row: &StoredDelivery,
    dispatch: &ChildDispatch,
    parent_call_id: &str,
    principal: Option<&Map<String, Value>>,
) -> Result<(), StoreError> {
    let (state, owner, task_title): (String, String, Option<Vec<u8>>) = query_as(
        "SELECT creation_state, product_id, task_title FROM view_agent
         WHERE session_id = $1 AND agent_id = $2 AND parent_agent_id = $3 AND parent_call_id = $4
           AND definition_name = $5 AND product_id = $6 FOR NO KEY UPDATE",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&row.source_agent)
    .bind(parent_call_id)
    .bind(&dispatch.definition_name)
    .bind(&row.product_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::RequestConflict)?;
    let task_title = task_title
        .map(String::from_utf8)
        .transpose()
        .map_err(|_| StoreError::InconsistentState)?;
    if task_title != dispatch.title {
        return Err(StoreError::RequestConflict);
    }
    let fact = dispatch.creation_fact(&owner, &row.source_agent, parent_call_id, principal)?;
    if state == "created" {
        let same: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM run_source_identity
               WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND source_key = $4
                 AND kind = 'session.created' AND creation_digest = $5 AND creation_format_version = $6)",
        )
        .bind(&row.product_id).bind(target.session_id).bind(target.agent_id).bind(&row.delivery_id)
        .bind(creation_identity_digest(&fact.content).as_slice()).bind(JOURNAL_FORMAT_VERSION)
        .fetch_one(connection).await.map_err(query_error)?;
        return if same {
            Ok(())
        } else {
            Err(StoreError::RequestConflict)
        };
    }
    if state != "dispatched" {
        return Err(StoreError::InconsistentState);
    }
    let (facts, states, context): (i64, i64, i64) = query_as(
        "WITH reserved AS (
            UPDATE view_agent SET journal_head = journal_head + 1
            WHERE session_id = $1 AND product_id = $10 AND parent_agent_id IS NULL AND creation_state = 'created'
              AND journal_head > 0
            RETURNING journal_head AS seq
         ), created AS (
            INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at, format_version, content, content_digest, product_id)
            SELECT $1, $2, seq, 'session.created', $3,
                   EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision, $4, $5, $6, $10
            FROM reserved RETURNING seq
         ), projected AS (
            UPDATE view_agent SET creation_state = 'created', metadata = $7, source_principal = $8,
                   dispatch_run = jsonb_build_object('parent_call_id', $11::text, 'trigger_request_id', $3::text,
                       'run_id', NULL, 'outcome', NULL, 'started_at', NULL, 'finished_at', NULL),
                   folded_through = created.seq, rev = 1, agent_rev = 1
            FROM created
            WHERE session_id = $1 AND agent_id = $2 AND product_id = $10 AND creation_state = 'dispatched' RETURNING rev
         ), background AS (
            INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
            SELECT $1, $2, created.seq, ord - 1, 'ctx:' || created.seq || ':' || (ord - 1), created.seq, message, $10
            FROM created CROSS JOIN unnest($9::text[]) WITH ORDINALITY AS t(message, ord) RETURNING idx
         )
         SELECT (SELECT count(*) FROM created), (SELECT count(*) FROM projected), (SELECT count(*) FROM background)",
    )
    .bind(target.session_id).bind(target.agent_id).bind(&row.delivery_id).bind(JOURNAL_FORMAT_VERSION)
    .bind(&fact.content).bind(&fact.digest).bind(fact.metadata_json()).bind(principal.map(canonical_object))
    .bind(dispatch.background.iter().map(Value::to_string).collect::<Vec<_>>())
    .bind(owner)
    .bind(parent_call_id)
    .fetch_one(connection).await.map_err(query_error)?;
    if facts != 1 || states != 1 || usize::try_from(context).ok() != Some(dispatch.background.len())
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn apply_stop(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    source_key: &str,
    by: StopSubagentBy,
    expected_run: Option<&str>,
    holder: &str,
    partial: Option<&crate::store::StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<Option<StoppedDelivery>, StoreError> {
    let prior: Option<(String, Option<String>, Option<String>, Option<String>)> = query_as(
        "SELECT identity.kind, identity.run_id,
                terminal.payload::json ->> 'outcome',
                terminal.payload::json #>> '{stop_reason,kind}'
         FROM run_source_identity AS identity
         LEFT JOIN view_timeline AS terminal
           ON terminal.product_id = identity.product_id
          AND terminal.session_id = identity.session_id AND terminal.agent_id = identity.agent_id
          AND terminal.entry_key = identity.run_id AND terminal.run_id = identity.run_id
          AND terminal.kind = 'run' AND terminal.last_seq = identity.seq
         WHERE identity.session_id = $1 AND identity.agent_id = $2
           AND identity.source_key = $3 AND identity.product_id = $4",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(source_key)
    .bind(product_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?;
    let (initiator, reason) = match by {
        StopSubagentBy::User => (StopInitiator::User, "user_stopped"),
        StopSubagentBy::Parent => (StopInitiator::Parent, "parent_stopped"),
    };
    if let Some((kind, run, outcome, stop_reason)) = prior {
        if kind != "run.ended"
            || outcome.as_deref() != Some("interrupted")
            || stop_reason.as_deref() != Some(reason)
            || expected_run.is_some_and(|expected| run.as_deref() != Some(expected))
        {
            return Err(StoreError::RequestConflict);
        }
        return Ok(None);
    }
    if by == StopSubagentBy::User && expected_run.is_none() {
        return Ok(None);
    }
    let (status, run): (String, Option<String>) = query_as(
        "SELECT status, run_id FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND parent_agent_id IS NOT NULL",
    )
    .bind(target.session_id).bind(target.agent_id).bind(product_id).fetch_optional(&mut *connection).await.map_err(query_error)?
    .ok_or(StoreError::AgentNotFound)?;
    if status == "idle" || expected_run.is_some_and(|expected| run.as_deref() != Some(expected)) {
        return Ok(None);
    }
    if status != "running" {
        return Err(StoreError::InconsistentState);
    }
    // The product is the stopped agent's own, read from its committed row in this
    // transaction alongside the status that authorized the stop.
    // CF-30: a delivered stop may persist a buffered partial `model.call`, so it
    // carries the provider's step-mask state into `close_delivered_run`.
    let stopped = close_delivered_run(
        connection, target, product_id, holder, initiator, source_key, partial, masks,
    ).await?;
    Ok(Some(StoppedDelivery {
        run_id: stopped.run_id,
        product_id: product_id.to_owned(),
        version: stopped.version,
        session_became_idle: stopped.session_became_idle,
    }))
}
