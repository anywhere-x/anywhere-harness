//! Source Journal acceptance and target-side facts for SQLite delivery.

use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::store::{
    DeliveryCommitStore, DeliveryEffect, ReplayReceipt, RunCommit, RunCommitOutcome,
    RunWriteGuard, StopInitiator, StoreError, ToolDelivery, ToolDeliveryAction,
    delivery::{
        AcceptedDelivery, ChildDispatch, StopSubagentBy, StoppedDelivery, delivery_id_for, plan_child_result,
        prepare_tool_delivery as prepare,
    },
    journal::{JOURNAL_FORMAT_VERSION, canonical_object, creation_identity_digest},
};

use super::{
    SqliteProvider, SqliteStore,
    delivery::{StoredDelivery, insert},
    internal_inbox,
    run::{Target, sql_sequence},
    stop::close_delivered_run,
};

pub(super) use crate::store::delivery::PreparedToolDelivery;

impl DeliveryCommitStore for SqliteProvider {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let (request, delivery) = prepare(request, delivery)?;
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| {
                store.commit_run_prepared(request, &guard, Some(&delivery))
            })
            .await
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let (request, delivery) = prepare(request, delivery)?;
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| {
                store.confirm_run_prepared(&request, Some(&delivery))
            })
            .await
    }
}

impl SqliteStore {
    pub fn commit_run_with_delivery(
        &mut self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<RunCommitOutcome, StoreError> {
        let (request, delivery) = prepare(request, delivery)?;
        self.commit_run_prepared(request, &RunWriteGuard::unrestricted(), Some(&delivery))
    }

    pub fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let (request, delivery) = prepare(request, delivery)?;
        self.confirm_run_prepared(&request, Some(&delivery))
    }
}

pub(super) fn record_dispatch(
    tx: &Transaction<'_>,
    source: Target<'_>,
    product: &str,
    seq: u64,
    revision: u64,
    dispatch: &PreparedToolDelivery,
) -> Result<(), StoreError> {
    let (parent, principal): (Option<String>, Option<String>) = tx
        .prepare_cached(
            "SELECT parent_agent_id, source_principal FROM view_agent
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND creation_state = 'created'",
        )?
        .query_row(params![source.session_id, source.agent_id, product], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    if let Some(principal) = &principal {
        let _: serde_json::Map<String, Value> =
            serde_json::from_str(principal).map_err(|_| StoreError::InconsistentState)?;
    }
    let (target, action) = match &dispatch.action {
        ToolDeliveryAction::CreateSubagent(data) => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            let child_id = dispatch
                .child_id
                .as_deref()
                .ok_or(StoreError::InconsistentState)?;
            validate_definition(tx, source, product, &data.definition_name)?;
            let inserted = tx.prepare_cached(
                "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
                       definition_name, agent_name, task_title, creation_state, status, folded_through, rev, agent_rev, inbox_rev,
                       subagent_change_rev)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?9, ?7, 'dispatched', 'idle', 0, 0, 0, 0, ?8)
                 ON CONFLICT (product_id, session_id, agent_id) DO NOTHING",
            )?.execute(params![source.session_id, child_id, product, source.agent_id, dispatch.call_id,
                data.definition_name, data.title, sql_sequence(revision)?, data.agent_name])?;
            if inserted != 1 {
                return Err(StoreError::RequestConflict);
            }
            (
                child_id,
                AcceptedDelivery::CreateSubagent {
                    dispatch: Box::new(data.clone()),
                    parent_call_id: dispatch.call_id.clone(),
                },
            )
        }
        ToolDeliveryAction::Resume(resume) => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            child_run(tx, source, product, &resume.child_agent_id)?;
            (
                &*resume.child_agent_id,
                AcceptedDelivery::Resume(resume.clone()),
            )
        }
        ToolDeliveryAction::SubagentMessage(progress) => {
            let parent = parent.as_deref().ok_or(StoreError::Forbidden)?;
            (parent, AcceptedDelivery::SubagentMessage(progress.clone()))
        }
        ToolDeliveryAction::StopSubagent { child_agent_id } => {
            if parent.is_some() {
                return Err(StoreError::Forbidden);
            }
            let hint_run_id = child_run(tx, source, product, child_agent_id)?;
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
        tx,
        product,
        &id,
        source.session_id,
        source.agent_id,
        target,
        &action,
        principal.as_deref(),
    )
}

fn validate_definition(
    tx: &Transaction<'_>,
    source: Target<'_>,
    product: &str,
    definition: &str,
) -> Result<(), StoreError> {
    let exists: bool = tx.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM view_agent AS a CROSS JOIN json_each(a.config, '$.subagents') AS d
               WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?4
                 AND d.type = 'object' AND d.value ->> '$.name' = ?3)",
    )?.query_row(params![source.session_id, source.agent_id, definition, product], |r| r.get(0))?;
    if exists {
        Ok(())
    } else {
        Err(StoreError::RequestConflict)
    }
}

fn child_run(tx: &Transaction<'_>, source: Target<'_>, product: &str, child: &str) -> Result<Option<String>, StoreError> {
    tx.prepare_cached(
        "SELECT run_id FROM view_agent WHERE session_id = ?1 AND agent_id = ?2
           AND parent_agent_id = ?3 AND product_id = ?4",
    )?.query_row(params![source.session_id, child, source.agent_id, product], |r| r.get(0))
        .optional()?.ok_or(StoreError::AgentNotFound)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn record_result(
    tx: &Transaction<'_>,
    source: Target<'_>,
    product: &str,
    parent: &str,
    run_id: &str,
    seq: u64,
    outcome: &str,
    answer: Option<(u64, &str)>,
) -> Result<(), StoreError> {
    let (title, principal, prior): (String, Option<String>, (Option<String>, Option<i64>)) = tx
        .prepare_cached(
            "SELECT last_title, source_principal, subagent_result, answer_seq FROM view_agent
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND run_id = ?4",
        )?
        .query_row(params![product, source.session_id, source.agent_id, run_id], |row| {
            let title = row.get(0)?;
            let principal = row.get(1)?;
            let prior = if answer.is_none() {
                (row.get(2)?, row.get(3)?)
            } else {
                (None, None)
            };
            Ok((title, principal, prior))
        })?;
    let result = plan_child_result(source.session_id, source.agent_id, seq, title, outcome, answer, prior)?;
    store_answer(tx, source, product, run_id, result.preview.as_deref(), result.answer_seq)?;
    insert(
        tx,
        product,
        &result.id,
        source.session_id,
        source.agent_id,
        parent,
        &result.action,
        principal.as_deref(),
    )
}

/// Store the active candidate or the bounded preview of a finished Run.
///
/// `answer_seq` is the journal sequence of the `model.call` row the answer
/// comes from (SA-04): the locator of the Run's public answer card. It stores
/// no text; the public reader follows it to the masked `view_timeline` card.
pub(super) fn project_answer(
    tx: &Transaction<'_>,
    source: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: u64,
    answer: &str,
) -> Result<(), StoreError> {
    let answer_seq = i64::try_from(seq).map_err(|_| StoreError::InconsistentState)?;
    store_answer(
        tx, source, product_id, run_id,
        Some(answer),
        Some(answer_seq),
    )
}

/// Write the private preview and the public answer locator of one Run.
pub(super) fn store_answer(
    tx: &Transaction<'_>,
    source: Target<'_>,
    product_id: &str,
    run_id: &str,
    answer: Option<&str>,
    answer_seq: Option<i64>,
) -> Result<(), StoreError> {
    let changed = tx.prepare_cached(
        "UPDATE view_agent SET subagent_result = ?1, answer_seq = ?2
         WHERE product_id = ?3 AND session_id = ?4 AND agent_id = ?5 AND run_id = ?6",
    )?.execute(params![
        answer,
        answer_seq,
        product_id,
        source.session_id,
        source.agent_id,
        run_id,
    ])?;
    if changed != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

pub(super) fn apply(
    tx: &Transaction<'_>,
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
    let mut stopped_run = None;
    let mut inbox = None;
    match &action {
        AcceptedDelivery::StopSubagent { stopped_by, run_id, .. } => {
            stopped_run = apply_stop(
                tx,
                target,
                &row.product_id,
                &row.delivery_id,
                *stopped_by,
                run_id.as_deref(),
                holder,
                partial,
                masks,
            )?;
        }
        _ => {
            let principal = row.principal()?;
            if let AcceptedDelivery::CreateSubagent {
                dispatch,
                parent_call_id,
            } = &action
            {
                create_child(
                    tx,
                    target,
                    row,
                    dispatch,
                    parent_call_id,
                    principal.as_ref(),
                )?;
            }
            let message = action
                .message(&row.delivery_id, &row.source_agent, principal)
                .ok_or(StoreError::InconsistentState)?;
            inbox = Some(internal_inbox::put(tx, target, Some(&row.product_id), &message)?);
        }
    }
    Ok(DeliveryEffect::Applied {
        session_id: row.session_id.clone(),
        agent_id: row.target_agent.clone(),
        inbox,
        stopped_run,
    })
}

fn create_child(
    tx: &Transaction<'_>,
    target: Target<'_>,
    row: &StoredDelivery,
    dispatch: &ChildDispatch,
    parent_call_id: &str,
    principal: Option<&serde_json::Map<String, Value>>,
) -> Result<(), StoreError> {
    let (state, owner): (String, String) = tx.prepare_cached(
        "SELECT creation_state, product_id FROM view_agent WHERE session_id = ?1 AND agent_id = ?2
           AND parent_agent_id = ?3 AND parent_call_id = ?4 AND definition_name = ?5 AND task_title = ?6
           AND product_id = ?7",
    )?.query_row(params![target.session_id, target.agent_id, row.source_agent, parent_call_id,
        dispatch.definition_name, dispatch.title, row.product_id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?.ok_or(StoreError::RequestConflict)?;
    let fact = dispatch.creation_fact(&owner, &row.source_agent, parent_call_id, principal)?;
    let identity_digest = creation_identity_digest(&fact.content);
    if state == "created" {
        let same: bool = tx.prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM run_source_identity
               WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND source_key = ?4
                 AND kind = 'session.created' AND creation_digest = ?5 AND creation_format_version = ?6)",
        )?.query_row(params![owner, target.session_id, target.agent_id, row.delivery_id, identity_digest.as_slice(),
            JOURNAL_FORMAT_VERSION], |r| r.get(0))?;
        return if same {
            Ok(())
        } else {
            Err(StoreError::RequestConflict)
        };
    }
    if state != "dispatched" {
        return Err(StoreError::InconsistentState);
    }
    let seq = sql_sequence(super::session_sequence::reserve(tx, &owner, target.session_id, 0, 1)? + 1)?;
    tx.prepare_cached(
        "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at, format_version, content, content_digest, product_id)
         VALUES (?1, ?2, ?3, 'session.created', ?4, unixepoch('subsec'), ?5, ?6, ?7, ?8)",
    )?.execute(params![target.session_id, target.agent_id, seq, row.delivery_id, JOURNAL_FORMAT_VERSION, fact.content, fact.digest, owner])?;
    record_creation_identity(tx, &owner, target, &row.delivery_id, &identity_digest)?;
    let updated = tx.prepare_cached(
        "UPDATE view_agent SET creation_state = 'created', metadata = ?3, source_principal = ?4,
                               dispatch_run = json_object('parent_call_id', ?7, 'trigger_request_id', ?8,
                                   'run_id', NULL, 'outcome', NULL, 'started_at', NULL, 'finished_at', NULL),
                               folded_through = ?5, rev = 1, agent_rev = 1
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?6 AND creation_state = 'dispatched'",
    )?.execute(params![target.session_id, target.agent_id, fact.metadata_json(),
        principal.map(canonical_object), seq, owner, parent_call_id, row.delivery_id])?;
    if updated != 1 {
        return Err(StoreError::InconsistentState);
    }
    if !dispatch.background.is_empty() {
        let mut statement = tx.prepare_cached(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
             VALUES (?1, ?2, ?3, ?4, 'ctx:' || ?3 || ':' || ?4, ?3, ?5, ?6)",
        )?;
        for (index, message) in dispatch.background.iter().enumerate() {
            statement.execute(params![
                target.session_id,
                target.agent_id,
                seq,
                sql_sequence(index as u64)?,
                message.to_string(),
                owner,
            ])?;
        }
    }
    Ok(())
}

pub(super) fn record_creation_identity(
    tx: &Transaction<'_>,
    product: &str,
    target: Target<'_>,
    source_key: &str,
    digest: &[u8; 32],
) -> Result<(), StoreError> {
    let written = tx.prepare_cached(
        "UPDATE run_source_identity SET creation_digest = ?5
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND source_key = ?4
           AND kind = 'session.created' AND creation_digest IS NULL",
    )?.execute(params![product, target.session_id, target.agent_id, source_key, digest.as_slice()])?;
    if written != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn apply_stop(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    source_key: &str,
    by: StopSubagentBy,
    expected_run: Option<&str>,
    holder: &str,
    partial: Option<&crate::store::StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<Option<StoppedDelivery>, StoreError> {
    let prior: Option<(String, Option<String>, Option<String>, Option<String>)> = tx
        .prepare_cached(
            "SELECT identity.kind, identity.run_id,
                    json_extract(terminal.payload, '$.outcome'),
                    json_extract(terminal.payload, '$.stop_reason.kind')
             FROM run_source_identity AS identity
             LEFT JOIN view_timeline AS terminal
               ON terminal.product_id = identity.product_id
              AND terminal.session_id = identity.session_id AND terminal.agent_id = identity.agent_id
              AND terminal.entry_key = identity.run_id AND terminal.run_id = identity.run_id
              AND terminal.kind = 'run' AND terminal.last_seq = identity.seq
             WHERE identity.session_id = ?1 AND identity.agent_id = ?2
               AND identity.source_key = ?3 AND identity.product_id = ?4",
        )?
        .query_row(
            params![target.session_id, target.agent_id, source_key, product_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let (initiator, reason) = match by {
        StopSubagentBy::User => (StopInitiator::User, "user_stopped"),
        StopSubagentBy::Parent => (StopInitiator::Parent, "parent_stopped"),
    };
    if let Some((kind, recorded_run, outcome, stop_reason)) = prior {
        if kind != "run.ended"
            || outcome.as_deref() != Some("interrupted")
            || stop_reason.as_deref() != Some(reason)
            || expected_run.is_some_and(|run| recorded_run.as_deref() != Some(run))
        {
            return Err(StoreError::RequestConflict);
        }
        return Ok(None);
    }
    if by == StopSubagentBy::User && expected_run.is_none() {
        return Ok(None);
    }
    let (status, run): (String, Option<String>) = tx.prepare_cached(
        "SELECT status, run_id FROM view_agent WHERE session_id = ?1 AND agent_id = ?2
           AND product_id = ?3 AND parent_agent_id IS NOT NULL",
    )?.query_row(params![target.session_id, target.agent_id, product_id], |r| Ok((r.get(0)?, r.get(1)?))).optional()?.ok_or(StoreError::AgentNotFound)?;
    if status == "idle" || expected_run.is_some() && expected_run != run.as_deref() {
        return Ok(None);
    }
    if status != "running" {
        return Err(StoreError::InconsistentState);
    }
    // A delivered stop carries the collector's partial: the interrupted
    // `model.call` it writes is masked with the step's configuration.
    let stopped = close_delivered_run(tx, target, product_id, holder, initiator, source_key, partial, masks)?;
    Ok(Some(StoppedDelivery {
        run_id: stopped.run_id,
        product_id: product_id.to_owned(),
        version: stopped.version,
        session_became_idle: stopped.session_became_idle,
    }))
}
