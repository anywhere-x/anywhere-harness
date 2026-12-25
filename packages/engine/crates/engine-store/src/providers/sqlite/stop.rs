use rusqlite::{OptionalExtension, Transaction, params};

use crate::store::{
    LeaseToken, RunCommit, RunCommitOutcome, RunCommitRow, RunVersion, StopAgent, StopInitiator,
    StopOutcome, StopPartialOutput, StopStore, StoreError,
    commit::PreparedRunCommit,
    journal::JOURNAL_FORMAT_VERSION,
    lease::LEASE_SECONDS,
    stop::{ClosedRun, StopRequest, partial::partial_model_rows, step_ended},
    valid_identifier,
};

use super::{
    SqliteProvider, SqliteStore,
    blocking::read_pending,
    commit::{read_open_pointers, write_batch},
    compaction::interrupt_compaction_for_stop,
    database::comparison_now,
    run::{
        AgentState, Target, read_active_run_card, read_agent_state_for_commit, require_active,
        sql_sequence,
    },
    parent_revision::ParentAdvance,
};

impl StopStore for SqliteProvider {
    async fn stop_agent_with_partial(
        &self,
        request: StopAgent<'_>,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        self.submit_stop(StopRequest::try_from(request)?, partial).await
    }

    async fn stop_run_with_partial(
        &self,
        request: StopAgent<'_>,
        run_id: &str,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        self.submit_stop(StopRequest::for_run(request, run_id)?, partial).await
    }
}

impl SqliteProvider {
    async fn submit_stop(
        &self,
        prepared: StopRequest,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        let reservation = self.admissions.reserve()?;
        let partial = partial.filter(|output| output.within_budget()).cloned();
        self.admissions
            .run(reservation, move |store| {
                store.stop_prepared(&prepared, partial.as_ref())
            })
            .await
    }
}

impl SqliteStore {
    pub fn stop_agent(&mut self, request: StopAgent<'_>) -> Result<StopOutcome, StoreError> {
        self.stop_prepared(&StopRequest::try_from(request)?, None)
    }

    fn stop_prepared(
        &mut self,
        request: &StopRequest,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        let target = Target {
            session_id: &request.session_id,
            agent_id: &request.agent_id,
        };
        // CF-30: the mask state is shared with the store; clone it out so the
        // transaction closure owns what it borrows.
        let masks = self.masks.clone();
        self.write(|transaction| {
            if !authorize_stop(transaction, request)? {
                return Ok(StopOutcome::Idle);
            }
            let ClosedRun { run_id, version, result_delivery_queued, session_became_idle } =
                close_current_run_with_partial(
                    transaction, target, &request.product.id, &request.holder, partial, &masks,
                )?;
            // C-01/L-05. write_batch deleted the replacement lease and projected the
            // interrupted, idle state. D-07 permits only queued user input to wake it.
            let wake = transaction
                .prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM inbox WHERE session_id = ?1 AND agent_id = ?2
                                AND product_id = ?3 AND kind = 'user_message' AND wake = 1)",
                )?
                .query_row(params![target.session_id, target.agent_id, request.product.id], |row| {
                    row.get(0)
                })?;
            Ok(StopOutcome::Accepted {
                run_id,
                version,
                wake,
                result_delivery_queued,
                session_became_idle,
            })
        })
    }
}

fn authorize_stop(
    transaction: &Transaction<'_>,
    request: &StopRequest,
) -> Result<bool, StoreError> {
    let product = &request.product;
    let (authorized, owner, archived, status, run_id): (_, Option<String>, _, Option<String>, Option<String>) = transaction
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?3 AND status = 'enabled'
                            AND product_auth_version = ?4 AND product_key_version = ?5
                            AND unixepoch('subsec') < ?6),
                    coalesce(a.product_id, (SELECT other.product_id FROM view_agent other
                        WHERE other.session_id = ?1 AND other.agent_id = ?2
                          AND other.creation_state = 'created' LIMIT 1)),
                    EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND product_id = ?3), a.status, a.run_id
             FROM (SELECT 1) AS scope LEFT JOIN view_agent AS a
               ON a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3 AND a.creation_state = 'created'",
        )?
        .query_row(params![request.session_id, request.agent_id, product.id, product.auth_version,
                           product.key_version, product.expires_at],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )?;
    request.needs_close(authorized, owner.as_deref(), archived, status.as_deref(), run_id.as_deref())
}

/// Close an authorized, running agent inside the caller's session write transaction.
/// The caller owns post-commit notifications and wake policy.
pub(super) fn close_current_run(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
) -> Result<(String, RunVersion), StoreError> {
    // Archiving closes an active Run with no user partial: the batch writes no
    // new model-output text, so no mask is needed and none is read.
    let closed = close_current_run_with_partial(
        transaction, target, product_id, holder, None, &Default::default(),
    )?;
    Ok((closed.run_id, closed.version))
}

fn close_current_run_with_partial(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    close_run(transaction, target, product_id, holder, StopInitiator::User, None, partial, masks)
}

pub(super) fn close_delivered_run(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    initiator: StopInitiator,
    source_key: &str,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    close_run(transaction, target, product_id, holder, initiator, Some(source_key), partial, masks)
}

fn close_run(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    initiator: StopInitiator,
    source_key: Option<&str>,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    // CF-30: the interrupted `model.call` this batch writes is projected with
    // the mask of the step it interrupts. A wired deployment reads the
    // configuration in the same agent-state statement this read always sent
    // (no extra statement); an unwired one reads exactly what it read before.
    let mut state = read_agent_state_for_commit(transaction, target, false, masks.is_wired(), product_id, masks)?;
    // BEGIN IMMEDIATE has fenced lease changes, including insertion when absent.
    let previous_lease: Option<(LeaseToken, f64)> = if partial.is_some() {
        transaction
            .prepare_cached(
                "SELECT token, expires_at FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
            )?
            .query_row(params![target.session_id, target.agent_id, state.product_id], |row| {
                Ok((LeaseToken(row.get(0)?), row.get(1)?))
            })
            .optional()?
    } else {
        None
    };
    let (lease, replaced_at) = reclaim_for_stop(transaction, target, &state.product_id, holder)?;
    let previous_lease = previous_lease
        .filter(|(_, expires_at)| *expires_at > replaced_at)
        .map(|(token, _)| token);
    SqliteStore::require_lease(transaction, target.session_id, target.agent_id, &lease)?;
    let run_id = state.run_id.as_deref().filter(|run| valid_identifier(run))
        .ok_or(StoreError::InconsistentState)?.to_owned();
    read_active_run_card(transaction, target, &run_id, &state, false)?;
    if interrupt_compaction_for_stop(transaction, target, &state, &run_id, &lease)? {
        // The interrupted compaction advanced the Journal in this transaction.
        // Plan the remainder from that high-water mark before closing the lease.
        state = read_agent_state_for_commit(transaction, target, false, masks.is_wired(), product_id, masks)?;
        require_active(&state, &run_id)?;
    }
    let mut rows = closure_rows(
        transaction,
        target,
        &state,
        &run_id,
        initiator,
        partial.zip(previous_lease.as_ref()),
    )?;
    if let Some(source_key) = source_key {
        rows.last_mut().ok_or(StoreError::InconsistentState)?.source_key = source_key.to_owned();
    }
    let batch = PreparedRunCommit::with_block_ends(RunCommit {
        product_id: &state.product_id,
        session_id: target.session_id,
        agent_id: target.agent_id,
        run_id: &run_id,
        lease: &lease,
        expected: state.version,
        rows: &rows,
    })?;
    let RunCommitOutcome::Committed { version, delta, .. } =
        write_batch(transaction, target, &state, &batch, ParentAdvance::First)?
    else {
        return Err(StoreError::InconsistentState);
    };
    Ok(ClosedRun {
        run_id,
        version,
        result_delivery_queued: delta.result_delivery_queued,
        session_became_idle: delta.session_became_idle,
    })
}

fn reclaim_for_stop(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
) -> Result<(LeaseToken, f64), StoreError> {
    // L-06. SQLite's clock is stable within the statement. Return the instant
    // used to replace the token so old expiry is checked at that same instant.
    Ok(transaction
        .prepare_cached(concat!(
            "INSERT INTO lease (session_id, agent_id, token, holder, expires_at, product_id)
         VALUES (?1, ?2, hex(randomblob(16)), ?3, unixepoch('subsec') + ?4, ?5)
         ON CONFLICT (product_id, session_id, agent_id) DO UPDATE SET
             token = excluded.token, holder = excluded.holder, expires_at = excluded.expires_at
         RETURNING token, ", comparison_now!(),
        ))?
        .query_row(
            params![target.session_id, target.agent_id, holder, LEASE_SECONDS, product_id],
            |row| Ok((LeaseToken(row.get(0)?), row.get(1)?)),
        )?)
}

fn closure_rows(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    initiator: StopInitiator,
    output: Option<(&StopPartialOutput, &LeaseToken)>,
) -> Result<Vec<RunCommitRow>, StoreError> {
    let mut rows = Vec::new();
    let clock: f64 = transaction.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?;
    let pending = read_pending(transaction, target, &state.product_id)?;
    let open = read_open_pointers(state)?;
    if !open.as_ref().into_iter().flat_map(|open| &open.tools)
        .filter_map(|tool| tool.block.as_ref().filter(|block| block.ended.is_none()))
        .map(|block| &block.block)
        .eq(pending.iter())
    {
        return Err(StoreError::InconsistentState);
    }
    if let Some(open) = open {
        let model_seq = sql_sequence(open.model_seq)?;
        let step = sql_sequence(state.step)?;
        let has_model: bool = transaction.prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM view_run_step WHERE session_id = ?1 AND agent_id = ?2
                           AND run_id = ?3 AND step = ?4 AND seq = ?5 AND product_id = ?6 AND type = 'model.call')",
        )?.query_row(params![target.session_id, target.agent_id, run_id, step, model_seq, state.product_id], |row| row.get(0))?;
        if !has_model {
            return Err(StoreError::InconsistentState);
        }
        // S-05. Cancel the pending blocks before closing any tools or boundaries.
        rows.extend(pending.iter().map(|block| block.kind.cancelled().row(&block.block_id, &block.call_id)));
        if open.tools.iter().any(|tool| tool.ended.is_none()) {
            // Use the durable declaration order and return only the call id, name and
            // dispatch time. The model answer and tool argument/result bodies stay in SQLite.
            let mut query = transaction.prepare_cached(
                "SELECT calls.value ->> '$.id', calls.value ->> '$.name',
                        dispatch.occurred_at
                 FROM view_run_step AS model CROSS JOIN json_each(model.content, '$.message.tool_calls') AS calls
                 LEFT JOIN json_each(?7) AS pointers ON pointers.key = calls.key
                 LEFT JOIN view_run_step AS dispatch ON dispatch.session_id = model.session_id
                      AND dispatch.product_id = model.product_id
                      AND dispatch.agent_id = model.agent_id AND dispatch.run_id = model.run_id
                      AND dispatch.step = model.step AND dispatch.type = 'tool.dispatched'
                      AND dispatch.seq = pointers.value ->> '$.dispatched'
                      AND dispatch.content ->> '$.call_id' = calls.value ->> '$.id'
                 WHERE model.session_id = ?1 AND model.agent_id = ?2 AND model.run_id = ?3
                   AND model.step = ?4 AND model.seq = ?5 AND model.format_version = ?6
                   AND model.product_id = ?8
                 ORDER BY calls.key",
            )?;
            let mut declared = query.query(params![
                target.session_id,
                target.agent_id,
                run_id,
                step,
                model_seq,
                JOURNAL_FORMAT_VERSION,
                open.encode_tools(),
                state.product_id,
            ])?;
            for tool in open.tools {
                let declaration = declared.next()?.ok_or(StoreError::InconsistentState)?;
                if declaration.get::<_, Option<String>>(0)?.as_deref()
                    != Some(tool.call_id.as_str())
                {
                    return Err(StoreError::InconsistentState);
                }
                if tool.ended.is_none() {
                    let name: String = declaration
                        .get::<_, Option<String>>(1)?
                        .ok_or(StoreError::InconsistentState)?;
                    let dispatched_at: Option<f64> = declaration.get(2)?;
                    if dispatched_at.is_some() != tool.dispatched.is_some()
                        || dispatched_at.is_some_and(|time| !time.is_finite())
                    {
                        return Err(StoreError::InconsistentState);
                    }
                    let under_approval = tool.block.as_ref().is_some_and(|block| {
                        block.ended.is_none() && block.block.kind.is_approval()
                    });
                    let ended = if under_approval {
                        initiator.approval_cancelled(run_id, &tool.call_id, &name, clock)
                    } else {
                        initiator.tool_ended(run_id, &tool.call_id, &name, clock, dispatched_at)
                    };
                    rows.push(ended);
                }
            }
            if declared.next()?.is_some() {
                return Err(StoreError::InconsistentState);
            }
        }
        rows.push(step_ended(run_id));
    } else if let Some((partial, previous_lease)) = output
        && partial.run_id == run_id
        && state.step.checked_add(1) == Some(partial.step)
        && let Ok(step) = i64::try_from(partial.step)
    {
        let has_model = transaction
            .prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM view_run_step WHERE session_id = ?1 AND agent_id = ?2
                                AND run_id = ?3 AND step = ?4 AND type = 'model.call'
                                AND seq > ?5 AND product_id = ?6)",
            )?
            .query_row(
                params![target.session_id, target.agent_id, run_id, step,
                        sql_sequence(state.last_step_end_seq.unwrap_or(0))?, state.product_id],
                |row| row.get(0),
            )?;
        if let Some(partial_rows) = partial_model_rows(
            Some(partial),
            Some(previous_lease),
            run_id,
            state.step,
            has_model,
            initiator,
            clock,
        ) {
            rows.extend(partial_rows);
        }
    }
    rows.push(initiator.run_ended(run_id, clock));
    Ok(rows)
}
