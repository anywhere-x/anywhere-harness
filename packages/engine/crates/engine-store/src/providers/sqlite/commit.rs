use rusqlite::{OptionalExtension, Row, Transaction, params};
#[cfg(feature = "exact-fault-hooks")]
use crate::store::RunRowKind;
use crate::store::{
    blocking::approval_config::{FrozenConfigRows, freeze_approvals},
    ClosedStepSnapshot, OpenStepSnapshot, ReplayReceipt, RunCommit, RunCommitOutcome,
    RunCommitStore, RunWriteGuard, StoreError,
    commit::{
        PreparedRow, PreparedRunCommit,
        facts::{StoredFact, snapshot_sequences, step_snapshot},
        projection::{
            ApprovalModel, CommitPlan, FoldedRow, OpenPointers,
            plan_commit_with_process_registry,
        },
    },
    journal::JOURNAL_FORMAT_VERSION,
};

use super::{
    SqliteProvider, SqliteStore,
    background_process::{advance_process_directory, register_background_process},
    compaction::{fold_run_usage, record_reactive_checkpoint},
    database::require_product_unarchived,
    delivery_facts::{self, PreparedToolDelivery},
    observe::{Projected, TimelineFact, direct_commit_docs, project_cards, project_cards_batch},
    run::{AgentState, Target, insert_context_at, read_agent_state_for_commit, require_active, sql_sequence},
    parent_revision::{ParentAdvance, raise},
};

pub(super) mod replay;

impl RunCommitStore for SqliteProvider {
    async fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let reservation = self.admissions.reserve()?;
        let request = PreparedRunCommit::try_from(request)?;
        self.admissions
            .run(reservation, move |store| {
                store.commit_run_prepared(request, &guard, None)
            })
            .await
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let reservation = self.admissions.reserve()?;
        let request = PreparedRunCommit::try_from(request)?.releasing_lease()?;
        self.admissions
            .run(reservation, move |store| {
                store.commit_run_prepared(request, &guard, None)
            })
            .await
    }

    async fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let request = PreparedRunCommit::try_from(request)?.releasing_lease()?;
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| {
                store.confirm_run_prepared(&request, None)
            })
            .await
    }

    async fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let request = PreparedRunCommit::try_from(request)?;
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| {
                store.confirm_run_prepared(&request, None)
            })
            .await
    }
}

impl SqliteStore {
    pub(super) fn confirm_run_prepared(
        &self,
        request: &PreparedRunCommit,
        delivery: Option<&PreparedToolDelivery>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        // A deferred transaction on the query-only connection checks the same
        // durable anchor and range as exact replay without a write fallback.
        let tx = self.connection()?.unchecked_transaction()?;
        require_product_unarchived(&tx, &request.product_id, &request.session_id)?;
        let version = replay::confirm(&tx, request, delivery)?;
        tx.commit()?;
        Ok(version)
    }

    pub fn commit_run(&mut self, request: RunCommit<'_>) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_prepared(
            PreparedRunCommit::try_from(request)?,
            &RunWriteGuard::unrestricted(),
            None,
        )
    }

    pub(super) fn commit_run_prepared(
        &mut self,
        mut request: PreparedRunCommit,
        guard: &RunWriteGuard,
        delivery: Option<&PreparedToolDelivery>,
    ) -> Result<RunCommitOutcome, StoreError> {
        let masks = self.masks.clone();
        self.write_guarded(guard, |transaction| {
            let target = Target {
                session_id: &request.session_id,
                agent_id: &request.agent_id,
            };
            require_product_unarchived(transaction, &request.product_id, target.session_id)?;
            if let Some(receipt) = replay::confirm(transaction, &request, delivery)? {
                return Ok(RunCommitOutcome::AlreadyCommitted { receipt });
            }
            let (lease_product, _) = Self::require_lease_product(
                transaction,
                target.session_id,
                target.agent_id,
                &request.lease,
            )?;
            if lease_product != request.product_id {
                return Err(StoreError::Forbidden);
            }
            // CF-30: a wired deployment also reads the configuration in this
            // same statement — the mask of the cards this batch projects is
            // built from it, with no extra statement. A batch with no
            // model-output card declares nothing to mask and skips the read.
            let state = read_agent_state_for_commit(
                transaction,
                target,
                request.checks_manual_compaction(),
                request.closes_text_step(),
                &request.product_id,
                &masks,
            )?;
            require_active(&state, &request.run_id)?;
            if request.expected.journal_seq != state.version.journal_seq
                || request.expected.revision > state.version.revision
            {
                return Err(StoreError::RequestConflict);
            }
            if state.pending_manual_compaction {
                return Err(StoreError::PendingManualCompaction);
            }
            if let Some(step_end) = request.fresh_step_end(state.open_model_seq, delivery)? {
                request.rows.insert(0, step_end);
            }
            // The same shape the agent-state statement built the document
            // columns for: a main agent's text-only final batch (C-03).
            let outcome = write_batch_with_delivery(
                transaction, target, &state, &request, ParentAdvance::First, delivery, request.closes_text_step(),
            )?;
            // Internal test fixture (`exact-fault-hooks`): scoped to this
            // generation's main-agent text close (the same shape the Store
            // recognizes in `closes_text_step`). Every closing row is inside
            // this transaction and the lease has been re-checked, but COMMIT
            // has not been issued. Reached only on the fresh-write path -- an
            // exact replay returned above as `AlreadyCommitted` and never
            // comes here. Stop/failed-start closes do not pass this gate.
            #[cfg(feature = "exact-fault-hooks")]
            if state.parent_agent_id.is_none()
                && let Some(cut) = crate::exact_fault::commit_cut(
                    request.closes_text_step(),
                    request.rows.iter().any(|row| row.kind == RunRowKind::ModelCall)
                        && request.rows.iter().any(|row| row.kind == RunRowKind::ToolDispatched),
                    request.tail() == crate::store::commit::CommitTail::Suspend,
                )
            {
                crate::exact_fault::pause(cut, target.session_id, target.agent_id);
            }
            // Internal test fixture (`exact-fault-hooks`): the batch carrying
            // the environment boundary notice has written its row and
            // re-checked the lease inside this transaction; COMMIT has not
            // been issued. The notice never shares a transaction with a text
            // close, a dispatch or a lease release, so it cannot reach the
            // gate above.
            #[cfg(feature = "exact-fault-hooks")]
            if state.parent_agent_id.is_none()
                && crate::exact_fault::is_prepared_boundary_notice(&request.rows)
            {
                crate::exact_fault::pause(
                    crate::exact_fault::Cut::BeforeBoundaryNoticeCommit,
                    target.session_id,
                    target.agent_id,
                );
            }
            Ok(outcome)
        })
    }
}

pub(super) fn write_batch(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    request: &PreparedRunCommit,
    advance: ParentAdvance,
) -> Result<RunCommitOutcome, StoreError> {
    write_batch_with_delivery(transaction, target, state, request, advance, None, false)
}

#[allow(clippy::too_many_arguments)]
fn write_batch_with_delivery(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    request: &PreparedRunCommit,
    advance: ParentAdvance,
    delivery: Option<&PreparedToolDelivery>,
    direct: bool,
) -> Result<RunCommitOutcome, StoreError> {
    let mut outcome = write_facts_with_delivery(transaction, target, state, &request.run_id, &request.rows, advance, delivery, direct)?;
    if let Some(run_id) = request.retired_hook_run() {
        transaction.execute(
            "DELETE FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND hook_run_id = ?3 AND product_id = ?4",
            params![target.session_id, target.agent_id, run_id, state.product_id],
        )?;
    }
    // L-04: the credential check or guarded deletion follows every write.
    let sample = if request.tail().releases_lease() {
        super::blocking::release_for_block(transaction, target, &request.lease)?;
        None
    } else {
        Some(SqliteStore::require_lease(transaction, target.session_id, target.agent_id, &request.lease)?)
    };
    if let RunCommitOutcome::Committed { lease_remaining_seconds, .. } = &mut outcome {
        *lease_remaining_seconds = sample;
    }
    Ok(outcome)
}

pub(super) fn write_facts(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    rows: &[PreparedRow],
) -> Result<RunCommitOutcome, StoreError> {
    write_facts_with_delivery(transaction, target, state, run_id, rows, ParentAdvance::First, None, false)
}

fn write_facts_with_delivery(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    rows: &[PreparedRow],
    advance: ParentAdvance,
    delivery: Option<&PreparedToolDelivery>,
    direct: bool,
) -> Result<RunCommitOutcome, StoreError> {
    let previous = state.version;
    let open = read_open_pointers(state)?;
    let head = super::session_sequence::reserve(transaction, &state.product_id, target.session_id, previous.journal_seq, rows.len())?;
    let mut plan = plan_commit_with_process_registry(
        previous, head, state.step, open, state.last_step_end_seq, rows, true,
    )?;
    plan.fold_metrics(state.model_metrics.as_deref(), run_id)?;
    plan.delta.context_used = fold_run_usage(
        transaction, target, &state.product_id, state.context_used,
        state.document.as_ref().and_then(|doc| doc.config.as_deref()), &plan.rows,
    )?;
    plan.delta.context_archive_seq = plan.context_archive_seq()?.map(|seq| seq as u64);
    plan.record_tool_state(run_id)?;
    let transport = plan.transport_update(run_id)?.into_columns();
    ensure_unused_calls(transaction, target, &state.product_id, &plan.model_call_ids)?;
    let version = plan.version;
    let catalogue = if plan.delta.tool_sources.is_empty() {
        Default::default()
    } else {
        let (raw, config): (Option<String>, Option<String>) = transaction.prepare_cached(
            "SELECT tool_sources, config FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
        )?.query_row(params![target.session_id, target.agent_id, state.product_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
        plan.catalogue(raw.as_deref(), config.as_deref(), state.mcp_config_source)?
    };
    // The session write lock keeps the other agents' status stable until commit.
    let (occurred_at, session_became_idle) = if plan.terminal.is_some() {
        transaction.prepare_cached(
            "SELECT unixepoch('subsec'), NOT EXISTS (
                 SELECT 1 FROM view_agent
                 WHERE product_id = ?1 AND session_id = ?2
                   AND agent_id != ?3 AND status = 'running'
             )",
        )?.query_row(
            params![state.product_id, target.session_id, target.agent_id],
            |row| Ok((row.get::<_, f64>(0)?, row.get::<_, bool>(1)?)),
        )?
    } else {
        (transaction.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?, false)
    };
    plan.stamp_messages(occurred_at);
    validate_approval_names(transaction, target, state, run_id, &plan)?;
    let mut projected = Projected::default();
    let mut batch_facts = Vec::new();
    let mut process_directory_rev = None;
    // A typed dispatch or process registration consumes its own journal row
    // before the next fact. Keep those checkpoints interleaved as before.
    let interleaved = delivery.is_some() || plan.rows.iter().any(|row| row.background_process.is_some());
    if !interleaved {
        append_rows(transaction, target, &state.product_id, run_id, &plan, &plan.rows,
            occurred_at, None, &catalogue.facts)?;
    }
    let mut masking = state.masks.for_commit(
        &state.product_id, target.session_id, target.agent_id,
        crate::store::step_mask::MaskConfig::read(
            state.document.as_ref().and_then(|document| document.config.as_deref()),
            state.config_seq,
        ),
    );
    for row in &plan.rows {
        let dispatch = delivery.filter(|delivery| delivery.source_key == row.draft.source_key);
        if interleaved {
            append_rows(transaction, target, &state.product_id, run_id, &plan, std::slice::from_ref(row),
                occurred_at, dispatch.map(|delivery| delivery.digest.as_str()), &catalogue.facts)?;
        }
        if let Some(dispatch) = dispatch {
            delivery_facts::record_dispatch(transaction, target, &state.product_id, row.seq, version.revision, dispatch)?;
        }
        if let Some(process) = row.background_process {
            let start = process.registration(&state.product_id, target.session_id, target.agent_id);
            let directory_rev = match process_directory_rev {
                Some(rev) => rev,
                None => {
                    let rev = advance_process_directory(transaction, &state.product_id, target.session_id)?;
                    process_directory_rev = Some(rev);
                    rev
                }
            };
            register_background_process(transaction, &start, sql_sequence(row.seq)?, occurred_at, directory_rev)?;
        }
        let mask = masking.for_fact(row.draft.kind.name())?;
        let fact = TimelineFact {
            session_id: target.session_id,
            agent_id: target.agent_id,
            seq: row.seq,
            rev: version.revision,
            run_id: Some(run_id),
            step: row.step,
            kind: row.draft.kind.name(),
            content: row.projected_content(),
            occurred_at,
        };
        // Main-agent facts never populate the child detail index. Pass their
        // complete batch to the shared planner, including tool dispatches.
        if !direct && plan.terminal.is_none() && state.parent_agent_id.is_none() {
            batch_facts.push((fact, mask));
        } else {
            projected.extend(project_cards(transaction, &state.product_id, fact, direct, mask.as_ref())?);
        }
        for write in row.context_writes() {
            let mut message = write.message.clone();
            crate::store::commit::projection::stamp_context_message(&mut message, occurred_at);
            insert_context_at(
                transaction,
                target.session_id,
                target.agent_id,
                &state.product_id,
                write.coordinate,
                &write.key,
                &message,
            )?;
        }
    }
    if !batch_facts.is_empty() {
        projected.extend(project_cards_batch(transaction, &state.product_id, &batch_facts)?);
    }
    replay::record(transaction, &state.product_id, target, rows, delivery, version,
        plan.first_seq, previous.journal_seq)?;
    project_step_recovery(transaction, target, state, run_id, &plan, occurred_at)?;
    if let (Some(terminal), Some(parent)) = (&plan.terminal, state.parent_agent_id.as_deref()) {
        delivery_facts::record_result(
            transaction, target, &state.product_id, parent, run_id, version.journal_seq,
            terminal.outcome, plan.subagent_answer(),
        )?;
        plan.delta.result_delivery_queued = true;
    } else if state.parent_agent_id.is_some() && let Some((seq, answer)) = plan.subagent_answer() {
        delivery_facts::project_answer(
            transaction, target, &state.product_id, run_id, seq, answer,
        )?;
    }
    super::tool_state::apply(
        transaction, &state.product_id, target.session_id, target.agent_id, &plan.delta.tool_state,
    )?;
    if let Some(workspaces) = &plan.delta.workspaces {
        let raw: String = transaction.prepare_cached(
            "SELECT config FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
        )?.query_row(params![target.session_id, target.agent_id, state.product_id], |row| row.get(0))?;
        let config = workspaces.apply_to_text(&raw)?;
        transaction.prepare_cached(
            "UPDATE view_agent SET config = ?3 WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?4",
        )?.execute(params![target.session_id, target.agent_id, config, state.product_id])?;
    }
    let parent_revision = project_agent(transaction, target, state, &plan, occurred_at, transport, advance, catalogue.projection)?;
    record_reactive_checkpoint(transaction, target, &state.product_id, plan.step, rows)?;
    if rows.iter().any(|row| row.kind.is_block()) {
        super::blocking::project_pending(transaction, target, &state.product_id, plan.open.as_ref())?;
    }
    let mut delta = plan.delta;
    delta.occurred_at = occurred_at;
    delta.session_became_idle = session_became_idle;
    delta.process_directory_revision = process_directory_rev;
    // A main agent's text-only final batch hands the documents it changed to the
    // publisher here, built from what this transaction already read and wrote.
    // Whatever it cannot rebuild exactly stays with the authorized reader.
    delta.observation = direct
        .then(|| {
            direct_commit_docs(
                target.session_id,
                target.agent_id,
                run_id,
                previous,
                version,
                state.config_seq,
                delta.context_used,
                plan.model_metrics.as_deref(),
                plan.step,
                occurred_at,
                state.parent_agent_id.as_deref(),
                state.document.as_ref()?,
                &projected,
            )
        })
        .flatten();
    Ok(RunCommitOutcome::Committed {
        previous,
        version,
        delta,
        // `write_batch_with_delivery` stamps the sample after every write.
        // A run-ending batch and a write that required no lease carry none.
        lease_remaining_seconds: None,
        parent_revision,
        // No commit transaction reads the product auth columns; the receipt
        // never adds a query for them.
        product_auth: None,
    })
}

fn validate_approval_names(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    plan: &CommitPlan<'_>,
) -> Result<(), StoreError> {
    match plan.approval_model(state.open_model_seq)? {
        None => Ok(()),
        Some(ApprovalModel::InBatch(model)) => plan.validate_approval_names(model),
        Some(ApprovalModel::Committed(seq)) => {
            let (content, digest, format): (String, String, i64) = transaction.prepare_cached(
                "SELECT content, content_digest, format_version FROM view_run_step
                 WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND seq = ?4
                   AND run_id = ?5 AND step = ?6 AND type = 'model.call'",
            )?.query_row(
                params![state.product_id, target.session_id, target.agent_id, sql_sequence(seq)?,
                    run_id, sql_sequence(plan.step)?],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ).optional()?.ok_or(StoreError::InconsistentState)?;
            plan.validate_approval_names(&ApprovalModel::decode(&content, &digest, format)?)
        }
    }
}

fn ensure_unused_calls(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    calls: &[&str],
) -> Result<(), StoreError> {
    if calls.is_empty() {
        return Ok(());
    }
    let calls = serde_json::to_string(calls).map_err(|_| StoreError::InconsistentState)?;
    let exists: bool = transaction
        .prepare_cached(
            "SELECT EXISTS (
                 SELECT 1 FROM completed_tool_call_identity
                 WHERE product_id = ?4 AND session_id = ?1 AND agent_id = ?2
                   AND call_id IN (SELECT value FROM json_each(?3))
             )",
        )?
        .query_row(params![target.session_id, target.agent_id, calls, product_id], |row| {
            row.get(0)
        })?;
    if exists {
        Err(StoreError::RequestConflict)
    } else {
        Ok(())
    }
}

// Six shared parameters plus at most ten per fact, below even SQLite's
// conservative 999-variable limit. Bind directly, without copying JSON bodies.
const FACT_PAGE: usize = 64;

fn bind_scope(
    statement: &mut rusqlite::Statement<'_>, target: Target<'_>, product_id: &str,
    run_id: &str, occurred_at: f64,
) -> Result<(), StoreError> {
    statement.raw_bind_parameter(1, product_id)?;
    statement.raw_bind_parameter(2, target.session_id)?;
    statement.raw_bind_parameter(3, target.agent_id)?;
    statement.raw_bind_parameter(4, run_id)?;
    statement.raw_bind_parameter(5, occurred_at)?;
    statement.raw_bind_parameter(6, JOURNAL_FORMAT_VERSION)?;
    Ok(())
}

fn append_rows(
    transaction: &Transaction<'_>, target: Target<'_>, product_id: &str, run_id: &str,
    plan: &CommitPlan<'_>, rows: &[FoldedRow<'_>], occurred_at: f64, delivery_digest: Option<&str>,
    catalogue: &std::collections::BTreeMap<u64, (String, String)>,
) -> Result<(), StoreError> {
    for page in rows.chunks(FACT_PAGE) {
        let values = std::iter::repeat_n("(?1,?2,?3,?4,?5,?6, ?,?,?,?,?,?,?,?,?,?)", page.len())
            .collect::<Vec<_>>().join(",");
        let mut statement = transaction.prepare_cached(&format!(
            "INSERT INTO journal (product_id, session_id, agent_id, run_id, occurred_at, format_version,
                seq, type, step, source_key, content, content_digest, call_id,
                commit_first_seq, commit_revision, delivery_digest) VALUES {values}
             ON CONFLICT (product_id, session_id, agent_id, source_key) WHERE source_key IS NOT NULL AND imported = 0 DO NOTHING"
        ))?;
        bind_scope(&mut statement, target, product_id, run_id, occurred_at)?;
        for (index, row) in page.iter().enumerate() {
            let fact = row.journal_fact(plan.first_seq, plan.version, catalogue);
            let (first, revision) = fact.batch.unzip();
            let at = 7 + index * 10;
            statement.raw_bind_parameter(at, sql_sequence(row.seq)?)?;
            statement.raw_bind_parameter(at + 1, fact.kind)?;
            statement.raw_bind_parameter(at + 2, fact.step.map(sql_sequence).transpose()?)?;
            statement.raw_bind_parameter(at + 3, fact.source_key)?;
            statement.raw_bind_parameter(at + 4, fact.content)?;
            statement.raw_bind_parameter(at + 5, fact.digest)?;
            statement.raw_bind_parameter(at + 6, fact.call_id)?;
            statement.raw_bind_parameter(at + 7, first.map(sql_sequence).transpose()?)?;
            statement.raw_bind_parameter(at + 8, revision.map(sql_sequence).transpose()?)?;
            statement.raw_bind_parameter(at + 9, delivery_digest)?;
        }
        if statement.raw_execute()? != page.len() { return Err(StoreError::RequestConflict); }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn project_agent(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    plan: &CommitPlan<'_>,
    occurred_at: f64,
    transport: (bool, Option<String>),
    advance: ParentAdvance,
    tool_sources: Option<String>,
) -> Result<Option<crate::store::observe::docs::ParentRevision>, StoreError> {
    let previous = state.version;
    let environment_notice_step = plan.environment_notice_step(state.step, state.environment_notice_step);
    let (open_model_seq, open_model_outcome, open_tools) = if let Some(open) = &plan.open {
        (
            Some(sql_sequence(open.model_seq)?),
            Some(open.outcome.as_str()),
            Some(open.encode_tools()),
        )
    } else {
        (None, None, None)
    };
    let (last_outcome, last_reason, finished_at) = if let Some(terminal) = &plan.terminal {
        (
            Some(terminal.outcome),
            Some(terminal.reason_text()),
            Some(occurred_at),
        )
    } else {
        (None, None, None)
    };
    let updated = transaction
        .prepare_cached(
            "UPDATE view_agent SET step = ?3, open_model_seq = ?4, open_model_outcome = ?5,
             open_tools = ?6, last_step_end_seq = ?7, folded_through = ?8, rev = ?9,
             agent_rev = CASE WHEN ?10 THEN ?9 ELSE agent_rev END,
             status = CASE WHEN ?11 IS NOT NULL THEN 'idle' ELSE status END,
             last_outcome = COALESCE(?11, last_outcome), last_reason = COALESCE(?12, last_reason),
             finished_at = COALESCE(?13, finished_at),
             first_round_finished_at = CASE WHEN ?13 IS NOT NULL AND first_round_started_at IS NOT NULL
                 THEN coalesce(first_round_finished_at, ?13) ELSE first_round_finished_at END,
             dispatch_run = CASE WHEN ?11 IS NOT NULL AND json_extract(dispatch_run, '$.run_id') = run_id
                 AND json_extract(dispatch_run, '$.finished_at') IS NULL
                 THEN json_set(dispatch_run, '$.outcome', ?11, '$.finished_at', ?13)
                 ELSE dispatch_run END,
             last_completed = CASE WHEN ?11 = 'completed' THEN ?13 ELSE last_completed END,
             last_model_transport = CASE WHEN ?14 THEN ?15 ELSE last_model_transport END,
             model_metrics = ?22, context_used = ?16, context_archive_seq = COALESCE(?21, context_archive_seq),
             processes_rev = CASE WHEN ?17 THEN ?9 ELSE processes_rev END,
             tool_sources = COALESCE(?18, tool_sources), environment_notice_step = ?20
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?19",
        )?
        .execute(params![
            target.session_id,
            target.agent_id,
            sql_sequence(plan.step)?,
            open_model_seq,
            open_model_outcome,
            open_tools,
            plan.last_step_end.map(sql_sequence).transpose()?,
            sql_sequence(plan.version.journal_seq)?,
            sql_sequence(plan.version.revision)?,
            plan.version.revision != previous.revision,
            last_outcome,
            last_reason,
            finished_at,
            transport.0,
            transport.1,
            plan.delta.context_used.map(sql_sequence).transpose()?,
            plan.rows.iter().any(|row| row.background_process.is_some()),
            tool_sources,
            state.product_id,
            environment_notice_step.map(sql_sequence).transpose()?,
            plan.context_archive_seq()?,
            plan.model_metrics.as_deref(),
        ])?;
    if updated != 1 {
        return Err(StoreError::InconsistentState);
    }
    // SV-10: this batch changed the subagent's agent-state document (SV-09), so the
    // parent's revision rises in the same transaction and its event pipe is told.
    // Only a batch that changed that document counts: `agent_rev` is the same
    // expression the UPDATE above used. The receipt names the parent revision
    // this statement committed.
    if advance.should_raise(previous, plan.version)
        && let Some(parent) = state.parent_agent_id.as_deref()
    {
        let (_, committed) = raise(transaction, &state.product_id, target.session_id, target.agent_id, parent)?;
        return Ok(Some(crate::store::observe::docs::ParentRevision {
            agent_id: parent.to_owned(),
            revision: committed,
        }));
    }
    Ok(None)
}

/// The open step of an agent whose state was read in this transaction. The
/// columns arrived with `state`, so this issues no statement of its own.
pub(super) fn read_open_pointers(state: &AgentState) -> Result<Option<OpenPointers>, StoreError> {
    state.open_pointers()
}

fn project_step_recovery(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    plan: &CommitPlan<'_>,
    occurred_at: f64,
) -> Result<(), StoreError> {
    let recovery = plan.recovery_writes(state.open_model_seq.is_some(), state.last_step_end_seq);
    if recovery.retire_previous {
        transaction.prepare_cached(
            "DELETE FROM view_run_step WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
        )?.execute(params![state.product_id, target.session_id, target.agent_id])?;
    }
    let frozen = if recovery.freeze_approvals {
        let source = transaction.prepare_cached(
            "SELECT config_seq, config, source_principal FROM view_agent
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
        )?.query_row(params![state.product_id, target.session_id, target.agent_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        freeze_approvals(plan, |seq| recovery.retained.contains_key(&seq), source)?
    } else {
        FrozenConfigRows::new()
    };
    for page in recovery.new_rows.chunks(FACT_PAGE) {
        let values = std::iter::repeat_n("(?1,?2,?3,?4,?5,?6, ?,?,?,?,?,?,?,?)", page.len())
            .collect::<Vec<_>>().join(",");
        let mut statement = transaction.prepare_cached(&format!(
            "INSERT INTO view_run_step (product_id, session_id, agent_id, run_id, occurred_at, format_version,
                seq, type, step, source_key, content, content_digest, approval_config, approval_config_digest)
             VALUES {values}"
        ))?;
        bind_scope(&mut statement, target, &state.product_id, run_id, occurred_at)?;
        for (index, row) in page.iter().enumerate() {
            let approval_config = frozen.get(&row.seq);
            let at = 7 + index * 8;
            statement.raw_bind_parameter(at, sql_sequence(row.seq)?)?;
            statement.raw_bind_parameter(at + 1, row.draft.kind.name())?;
            statement.raw_bind_parameter(at + 2, row.step.map(sql_sequence).transpose()?)?;
            statement.raw_bind_parameter(at + 3, &row.draft.source_key)?;
            statement.raw_bind_parameter(at + 4, &row.draft.serialized)?;
            statement.raw_bind_parameter(at + 5, &row.draft.digest)?;
            statement.raw_bind_parameter(at + 6, approval_config.map(|pair| &pair.0))?;
            statement.raw_bind_parameter(at + 7, approval_config.map(|pair| &pair.1))?;
        }
        if statement.raw_execute()? != page.len() { return Err(StoreError::InconsistentState); }
    }
    Ok(())
}

pub(super) fn read_step_snapshot(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
) -> Result<(Option<OpenStepSnapshot>, Option<ClosedStepSnapshot>), StoreError> {
    let open = read_open_pointers(state)?;
    let sequences = snapshot_sequences(open.as_ref(), state.last_step_end_seq);
    let facts = if sequences.is_empty() {
        Vec::new()
    } else {
        let sequences =
            serde_json::to_string(&sequences).map_err(|_| StoreError::InconsistentState)?;
        let mut statement = transaction.prepare_cached(
            "SELECT seq, run_id, type, step, source_key, format_version, content, content_digest, occurred_at
             FROM view_run_step WHERE session_id = ?1 AND agent_id = ?2
               AND seq IN (SELECT value FROM json_each(?3)) AND product_id = ?4",
        )?;
        statement
            .query_map(
                params![target.session_id, target.agent_id, sequences, state.product_id],
                stored_fact,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    step_snapshot(run_id, state.step, open, state.last_step_end_seq, facts)
}

fn stored_fact(row: &Row<'_>) -> rusqlite::Result<StoredFact> {
    Ok(StoredFact {
        seq: required_sequence(row, 0)?,
        run_id: row.get(1)?,
        kind: row.get(2)?,
        step: optional_sequence(row, 3)?,
        source_key: row.get(4)?,
        format: row.get(5)?,
        content: row.get(6)?,
        digest: row.get(7)?,
        occurred_at: row.get(8)?,
    })
}

fn required_sequence(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    sqlite_unsigned(index, row.get(index)?)
}

fn optional_sequence(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| sqlite_unsigned(index, value))
        .transpose()
}

fn sqlite_unsigned(index: usize, value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use rusqlite::{
        hooks::{AuthAction, AuthContext, Authorization},
        params,
    };
    use serde_json::{Map, Value, json};

    use super::*;
    use crate::store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, ChildConfigUpdate, ChildDispatch,
        ChildPermission, ChildResume, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect, ForkOutcome, LeaseStore,
        MessageAdmission, NewSession, PreparedUserMessage, ProductSource, RewindForkStore,
        RunCommitRow, RunIntakeStore, RunRowKind, RunVersion, ScheduledAdmissionStore,
        SessionAdmission, SessionFork, SessionRewind, ToolDelivery, ToolDeliveryAction,
        child_agent_id_for,
        observe::{ObserveStore, SessionHistoryRead, SessionObservationTarget},
    };

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "sqlite-public-mirror-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    const MAIN: &str = "main";

    fn fields(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
        RunCommitRow {
            kind,
            source_key: source_key.to_owned(),
            content: fields(content),
        }
    }

    fn config_with_subagent() -> Map<String, Value> {
        fields(json!({
            "models": [{
                "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
                "base_url": "http://127.0.0.1:9/v1",
            }],
            "agent": {
                "name": "assistant", "label": "Fixture",
                "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
            },
            "permission": {"preset": "readonly"},
            "subagents": [{"name": "reader"}],
        }))
    }

    async fn open_fixture(name: &str) -> (tempfile::TempDir, std::path::PathBuf, SqliteProvider, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        let provider = SqliteProvider::open(&path, NonZeroU16::new(2).unwrap()).await.unwrap();
        rusqlite::Connection::open(&path).unwrap().execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, 'fixture', 'fixture-key', '2026-01-01T00:00:00Z')",
            [PRODUCT.product_id],
        ).unwrap();
        let background = CreationBackground::new(vec![
            json!({"role": "user", "content": "seed background"}),
        ]).unwrap();
        let SessionAdmission::Created(session) = provider.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: MAIN, metadata: None },
            background,
        ).await.unwrap() else {
            panic!("fixture should create a session");
        };
        (dir, path, provider, session)
    }

    // @proves CF-30
    #[tokio::test]
    async fn model_and_dispatch_in_one_commit_share_one_mask_lookup() {
        use std::sync::atomic::Ordering;
        use crate::store::{OutputMaskFactory, observe::OutputMask};
        let (_dir, path, provider, session) = open_fixture("commit-mask.db").await;
        let provider = provider.with_output_mask_factory(OutputMaskFactory::new(|_| {
            Some(OutputMask::new(|text| text.replace("SECRET", "[redacted]")))
        }));
        provider.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: "start",
            title: Some("SECRET"), body: "input", config: &config_with_subagent(), metadata: None,
        }).await.unwrap();
        let lease = provider.acquire_lease(&session, MAIN, "worker").await.unwrap().unwrap().token;
        let opened = provider.open_run(&session, MAIN, "run", &lease).await.unwrap().unwrap();
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "SECRET answer", "tool_calls": [
                    {"id": "read", "name": "Read", "arguments": {"path": "SECRET"}},
                ]},
            })),
            row(RunRowKind::ToolDispatched, "dispatch", json!({
                "call_id": "read", "arguments": {"path": "SECRET"}, "allow_basis": {},
            })),
        ];
        let before = provider.masks.lookups.load(Ordering::Relaxed);
        let version = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "run", lease: &lease, expected: opened.snapshot.version, rows: &rows,
        }).await.unwrap()).await;
        let inspect = rusqlite::Connection::open(&path).unwrap();
        let cards: Vec<(String, String)> = inspect.prepare(
            "SELECT kind, payload FROM view_timeline WHERE session_id = ?1 AND agent_id = ?2",
        ).unwrap().query_map(params![session, MAIN], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap().collect::<Result<_, _>>().unwrap();
        assert!(cards.iter().any(|(_, payload)| payload.contains("[redacted] answer")));
        assert!(cards.iter().any(|(_, payload)| payload.contains("\"path\":\"[redacted]\"")));
        assert!(cards.iter().any(|(kind, payload)| kind == "run" && payload.contains("SECRET")));
        let after = provider.masks.lookups.load(Ordering::Relaxed);
        assert_eq!(after - before, 1, "the two output facts use one memo lookup");
        committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "run", lease: &lease, expected: version,
            rows: &[row(RunRowKind::ToolEnded, "ended", json!({
                "call_id": "read", "outcome": "completed",
                "message": {"role":"tool", "tool_call_id":"read", "content":"SECRET result"},
            }))],
        }).await.unwrap()).await;
        assert_eq!(provider.masks.lookups.load(Ordering::Relaxed), after + 1, "a later commit starts a fresh lookup");
    }

    #[tokio::test]
    async fn ordinary_tool_dispatch_batches_journal_and_recovery_inserts() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

        let (_dir, path, provider, session) = open_fixture("dispatch-inserts.db").await;
        let config = config_with_subagent();
        provider.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: "start",
            title: None, body: "read a file", config: &config, metadata: None,
        }).await.unwrap();
        let lease = provider.acquire_lease(&session, MAIN, "worker").await.unwrap().unwrap().token;
        let opened = provider.open_run(&session, MAIN, "run", &lease).await.unwrap().unwrap();
        let previous = opened.snapshot.version;
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "read", "name": "Read", "arguments": {"path": "example.txt"}},
                ]},
            })),
            row(RunRowKind::ToolDispatched, "dispatch", json!({
                "call_id": "read", "arguments": {"path": "example.txt"}, "allow_basis": {},
            })),
        ];
        let request = RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "run", lease: &lease, expected: previous, rows: &rows,
        };

        let inserts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let observed = inserts.clone();
        provider.admissions.store.lock().await.connection_mut().trace_v2(
            TraceEventCodes::SQLITE_TRACE_PROFILE,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Profile(statement, _) = event {
                    let sql = statement.sql();
                    let mut words = sql.split_whitespace();
                    if let (Some("INSERT"), Some("INTO"), Some(table)) =
                        (words.next(), words.next(), words.next())
                    {
                        let table = table.split('(').next().unwrap();
                        match table {
                            "journal" => { observed[0].fetch_add(1, Ordering::Relaxed); }
                            "view_run_step" => { observed[1].fetch_add(1, Ordering::Relaxed); }
                            _ => (),
                        }
                    }
                }
            }),
        ).unwrap();

        let version = committed(provider.commit_run(request).await.unwrap()).await;
        let actual_inserts = inserts.each_ref().map(|count| count.load(Ordering::Relaxed));
        assert_eq!(version.journal_seq, previous.journal_seq + 3);
        assert_eq!(version.revision, previous.revision + 1);

        let inspect = rusqlite::Connection::open(&path).unwrap();
        let facts: Vec<(i64, String, String, String)> = inspect.prepare(
            "SELECT seq, type, source_key, content FROM journal
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND run_id = ?4 AND seq > ?5
             ORDER BY seq",
        ).unwrap().query_map(
            params![PRODUCT.product_id, session, MAIN, "run", sql_sequence(previous.journal_seq).unwrap()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ).unwrap().collect::<rusqlite::Result<_>>().unwrap();
        assert_eq!(facts.len(), rows.len());
        for (index, ((seq, kind, key, content), expected)) in facts.iter().zip(&rows).enumerate() {
            assert_eq!(u64::try_from(*seq).unwrap(), previous.journal_seq + index as u64 + 1);
            assert_eq!(kind, expected.kind.name());
            assert_eq!(key, &expected.source_key);
            assert_eq!(serde_json::from_str::<Value>(content).unwrap(), Value::Object(expected.content.clone()));
        }

        let resumed = provider.open_run(&session, MAIN, "run", &lease).await.unwrap().unwrap();
        assert_eq!(resumed.kind, crate::store::OpenedRunKind::Resumed);
        assert_eq!(resumed.snapshot.version, version);
        let open = resumed.snapshot.open_step.unwrap();
        let Some(Value::Object(mut reply)) = open.reply else { panic!("expected recovered model reply") };
        assert!(reply.remove("timestamp").and_then(|value| value.as_f64()).is_some_and(f64::is_finite));
        assert_eq!(&Value::Object(reply), &rows[1].content["message"]);
        assert!(open.completed_tools.is_empty());
        let [tool] = open.tools.as_slice() else { panic!("expected one unsettled tool") };
        assert_eq!(tool.call_id, "read");
        assert!(tool.dispatch.as_ref().and_then(|dispatch| dispatch.started_at).is_some());

        let receipt = provider.confirm_run_commit(request).await.unwrap().unwrap();
        assert_eq!(receipt.version, version);
        assert_eq!(receipt.first_seq.get(), previous.journal_seq + 1);
        assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(previous.journal_seq));
        assert!(matches!(provider.commit_run(request).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt: replay } if replay == receipt));
        assert_eq!(inserts.each_ref().map(|count| count.load(Ordering::Relaxed)), actual_inserts);
        assert_eq!(actual_inserts, [1, 1], "PROFILE INSERT counts for [journal, view_run_step]");
    }

    fn read_context_rows(path: &std::path::Path, session: &str, agent: &str) -> Vec<(i64, i64, String, Option<String>)> {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn.prepare(
            "SELECT seq, idx, state, message FROM view_context
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3
             ORDER BY seq, idx",
        ).unwrap();
        stmt.query_map(params![PRODUCT.product_id, session, agent], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        }).unwrap().collect::<rusqlite::Result<_>>().unwrap()
    }

    /// The view keeps no public copy of a model answer: only the private
    /// `message`. The public copy lives in the masked timeline card alone.
    fn context_columns(path: &std::path::Path) -> Vec<String> {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn.prepare("SELECT name FROM pragma_table_info('view_context') ORDER BY cid").unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap()
    }

    /// The child's private preview and the journal sequence its public answer
    /// card is read from (SA-04). No public text is stored here.
    fn read_child_results(path: &std::path::Path, session: &str, child: &str) -> (Option<String>, Option<i64>) {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(
            "SELECT subagent_result, answer_seq FROM view_agent
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
            params![PRODUCT.product_id, session, child],
            |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap()
    }

    /// The sequence of the one `model.call` journal row a source key names.
    fn model_row_seq(path: &std::path::Path, session: &str, agent: &str, source_key: &str) -> i64 {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(
            "SELECT seq FROM journal WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND source_key = ?4",
            params![PRODUCT.product_id, session, agent, source_key],
            |r| r.get::<_, i64>(0),
        ).unwrap()
    }

    /// What the public subagent snapshot shows as the child's answer preview.
    async fn public_result_preview(provider: &SqliteProvider, session: &str) -> String {
        let SessionHistoryRead::Page { page, .. } = provider.session_observation_history(
            PRODUCT,
            SessionObservationTarget { session_id: session, agent_id: Some(MAIN) },
            1, 0, None,
        ).await.unwrap() else { panic!("expected opening page"); };
        let opening = page.opening.expect("opening snapshot");
        let [item] = opening.subagents.items.as_slice() else { panic!("expected one child"); };
        item.result_preview.clone()
    }

    async fn deny_journal_reads(provider: &SqliteProvider) {
        let mut obs = provider.observations.store.lock().await;
        let conn = obs.connection_mut();
        conn.flush_prepared_statement_cache();
        conn.authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
    }

    async fn allow_all_reads(provider: &SqliteProvider) {
        let mut obs = provider.observations.store.lock().await;
        obs.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
    }

    async fn pop_result_body(provider: &SqliteProvider, path: &std::path::Path, session: &str) -> String {
        let due = provider.due_deliveries(provider.delivery_scan_boundary().await.unwrap(), None, 5).await.unwrap();
        assert_eq!(due.len(), 1, "expected one ReturnResult outbox row");
        let claim = provider.claim_delivery_candidate(&due[0]).await.unwrap().unwrap();
        let effect = provider.apply_delivery(&claim, "pump").await.unwrap();
        let DeliveryEffect::Applied {
            inbox: Some(receipt), ..
        } = effect else {
            panic!("expected ReturnResult inbox delivery");
        };
        let MessageAdmission::Delivered(inbox) = receipt.admission else {
            panic!("expected fresh inbox delivery, got {:?}", receipt.admission);
        };
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(
            "SELECT body FROM inbox WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND arrival = ?4",
            params![PRODUCT.product_id, session, MAIN, inbox.arrival],
            |r| r.get::<_, String>(0),
        ).unwrap()
    }

    async fn resume_child(
        provider: &SqliteProvider,
        session: &str,
        child: &str,
        tag: &str,
        config: &Map<String, Value>,
    ) {
        let (_, adm) = provider.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: session, agent_id: "", request_id: &format!("req-{tag}"),
            title: Some("Parent"), body: "resume", config, metadata: None,
        }).await.unwrap();
        assert!(matches!(adm.admission, MessageAdmission::Delivered(_)));
        let lease = provider.acquire_lease(session, MAIN, "worker").await.unwrap().unwrap().token;
        let open = provider.open_run(session, MAIN, &format!("prun-{tag}"), &lease).await.unwrap().unwrap();
        let call = format!("resume-call-{tag}");
        let v = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: session, agent_id: MAIN,
            run_id: &format!("prun-{tag}"), lease: &lease, expected: open.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, &format!("ps-{tag}"), json!({})),
                row(RunRowKind::ModelCall, &format!("pm-{tag}"), json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "", "tool_calls": [
                        {"id": call, "name": "Resume", "arguments": {}},
                    ]},
                })),
            ],
        }).await.unwrap()).await;
        let dispatch_key = format!("pd-{tag}");
        let rows = [
            row(RunRowKind::ToolDispatched, &dispatch_key, json!({
                "call_id": call, "arguments": {}, "allow_basis": {},
            })),
            row(RunRowKind::ToolEnded, &format!("pe-{tag}"), json!({
                "call_id": call, "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": call, "content": "resumed", "tool_name": "Resume", "is_error": false},
            })),
            row(RunRowKind::StepEnded, &format!("pse-{tag}"), json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, &format!("pre-{tag}"), json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
            })),
        ];
        let resume_action = ToolDeliveryAction::Resume(ChildResume {
            child_agent_id: child.to_owned(),
            title: format!("Resume {tag}"),
            body: "continue".into(),
            update: ChildConfigUpdate {
                changed: Map::new(),
                removed: Vec::new(),
                workspace_fallback: None,
            },
            permission: ChildPermission::Inherit,
        });
        committed(provider.commit_run_with_delivery(
            RunCommit {
                product_id: PRODUCT.product_id, session_id: session, agent_id: MAIN,
                run_id: &format!("prun-{tag}"), lease: &lease, expected: v, rows: &rows,
            },
            ToolDelivery {
                dispatch_source_key: &dispatch_key,
                action: &resume_action,
            },
            RunWriteGuard::unrestricted(),
        ).await.unwrap()).await;
        let due = provider.due_deliveries(provider.delivery_scan_boundary().await.unwrap(), None, 5).await.unwrap();
        assert_eq!(due.len(), 1);
        let claim = provider.claim_delivery_candidate(&due[0]).await.unwrap().unwrap();
        assert!(matches!(provider.apply_delivery(&claim, "pump").await.unwrap(), DeliveryEffect::Applied { .. }));
    }

    async fn committed(outcome: RunCommitOutcome) -> RunVersion {
        match outcome {
            RunCommitOutcome::Committed { version, .. } => version,
            other => panic!("expected fresh commit, got {other:?}"),
        }
    }

    // @proves CF-30
    #[tokio::test]
    async fn private_context_survives_commit_restore_rewind_and_fork_without_public_copies() {
        let (_dir, path, provider, session) = open_fixture("private-context.db").await;
        let config = config_with_subagent();

        // Run 1: model call and tool end.
        let (_, adm) = provider.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: "r1",
            title: Some("Run 1"), body: "hello 1", config: &config, metadata: None,
        }).await.unwrap();
        assert!(matches!(adm.admission, MessageAdmission::Delivered(_)));
        let lease = provider.acquire_lease(&session, MAIN, "worker").await.unwrap().unwrap().token;
        let opened = provider.open_run(&session, MAIN, "run-1", &lease).await.unwrap().unwrap();
        let run1_end = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "run-1", lease: &lease, expected: opened.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "r1-step", json!({})),
                row(RunRowKind::ModelCall, "r1-model", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {
                        "role": "assistant", "content": "step1 SECRET",
                        "tool_calls": [{"id": "c1", "name": "Read", "arguments": {"path": "/tmp/SECRET"}}],
                    },
                })),
                row(RunRowKind::ToolDispatched, "r1-dispatch", json!({
                    "call_id": "c1", "arguments": {"path": "/tmp/SECRET"}, "allow_basis": {},
                })),
                row(RunRowKind::ToolEnded, "r1-tool", json!({
                    "call_id": "c1", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "c1", "content": "tool raw", "tool_name": "Read", "is_error": false},
                })),
                row(RunRowKind::StepEnded, "r1-step-end", json!({"outcome": "completed"})),
                row(RunRowKind::RunEnded, "r1-end", json!({
                    "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
                })),
            ],
        }).await.unwrap()).await;

        // Run 2: another unaltered private model message.
        let (_, adm) = provider.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: "r2",
            title: Some("Run 2"), body: "hello 2", config: &config, metadata: None,
        }).await.unwrap();
        assert!(matches!(adm.admission, MessageAdmission::Delivered(_)));
        let lease2 = provider.acquire_lease(&session, MAIN, "worker").await.unwrap().unwrap().token;
        let opened2 = provider.open_run(&session, MAIN, "run-2", &lease2).await.unwrap().unwrap();
        // Raw model continuation context stays unmasked.
        assert!(opened2.snapshot.context.iter().any(|m| m["content"] == "step1 SECRET"));
        let run2_end = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "run-2", lease: &lease2, expected: opened2.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "r2-step", json!({})),
                row(RunRowKind::ModelCall, "r2-model", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "second SECRET", "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "r2-step-end", json!({"outcome": "completed"})),
                row(RunRowKind::RunEnded, "r2-end", json!({
                    "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
                })),
            ],
        }).await.unwrap()).await;

        let committed_rows = read_context_rows(&path, &session, MAIN);
        assert!(!context_columns(&path).iter().any(|name| name == "public_output"));
        assert!(committed_rows.iter().any(|(_, _, _, message)|
            message.as_deref().is_some_and(|text| text.contains("step1 SECRET"))));
        assert!(committed_rows.iter().any(|(_, _, _, message)|
            message.as_deref().is_some_and(|text| text.contains("second SECRET"))));

        let target = ArchiveTarget { product: PRODUCT, session_id: &session };
        provider.archive_current(ArchiveSession {
            target, retention_seconds: 120.0, close_active: true, holder: "archiver",
        }, "arch-1").await.unwrap();
        provider.restore_current(target, "rest-1").await.unwrap();
        let restored_rows = read_context_rows(&path, &session, MAIN);
        assert_eq!(restored_rows, committed_rows);

        let ForkOutcome::Forked { session_id: forked, .. } = provider.fork_session(SessionFork {
            product: PRODUCT, source_session_id: &session, request_id: "fork-1",
            checkpoint_id: &format!("cp-{}", run2_end.journal_seq),
        }).await.unwrap() else {
            panic!("expected fork");
        };
        let forked_rows = read_context_rows(&path, &forked, MAIN);
        assert!(forked_rows.iter().any(|(_, _, _, message)|
            message.as_deref().is_some_and(|text| text.contains("step1 SECRET"))));

        provider.rewind_session(SessionRewind {
            product: PRODUCT, session_id: &session, request_id: "rewind-1",
            checkpoint_id: &format!("cp-{}", run1_end.journal_seq),
        }).await.unwrap();
        let rewound_rows = read_context_rows(&path, &session, MAIN);
        assert!(rewound_rows.iter().any(|(_, _, _, message)|
            message.as_deref().is_some_and(|text| text.contains("step1 SECRET"))));
        assert!(!rewound_rows.iter().any(|(_, _, _, message)|
            message.as_deref().is_some_and(|text| text.contains("second SECRET"))));
    }

    // @proves CF-30 SA-04
    #[tokio::test]
    async fn child_result_points_to_its_completed_run_answer_card() {
        let (_dir, path, provider, session) = open_fixture("child-public-result.db").await;
        let provider = provider.with_output_mask_factory(crate::store::OutputMaskFactory::new(|_| {
            Some(crate::store::observe::OutputMask::new(|text| text.replace("SECRET", "[redacted]")))
        }));
        let config = config_with_subagent();
        let private = format!("raw SECRET {} tail", "界".repeat(400));
        let safe = "raw [redacted] ".to_owned() + &"界".repeat(385);

        // Dispatch a child from the main agent.
        let (_, adm) = provider.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "", request_id: "main-1",
            title: Some("Parent"), body: "spawn child", config: &config, metadata: None,
        }).await.unwrap();
        assert!(matches!(adm.admission, MessageAdmission::Delivered(_)));
        let parent_lease = provider.acquire_lease(&session, MAIN, "worker").await.unwrap().unwrap().token;
        let parent_open = provider.open_run(&session, MAIN, "parent-run", &parent_lease).await.unwrap().unwrap();
        let v = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "parent-run", lease: &parent_lease, expected: parent_open.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "p-step-1", json!({})),
                row(RunRowKind::ModelCall, "p-model-1", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "", "tool_calls": [
                        {"id": "spawn-call", "name": "Spawn", "arguments": {}},
                    ]},
                })),
            ],
        }).await.unwrap()).await;
        let child = child_agent_id_for(&session, "spawn-call").unwrap();
        let dispatch_rows = [
            row(RunRowKind::ToolDispatched, "p-dispatch-spawn", json!({
                "call_id": "spawn-call", "arguments": {}, "allow_basis": {},
            })),
            row(RunRowKind::ToolEnded, "p-end-spawn", json!({
                "call_id": "spawn-call", "outcome": "completed",
                "message": {"role": "tool", "tool_call_id": "spawn-call", "content": "spawned", "tool_name": "Spawn", "is_error": false},
            })),
            row(RunRowKind::StepEnded, "p-step-1-end", json!({"outcome": "completed"})),
        ];
        let create_action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(),
            agent_name: None,
            title: Some("Child task".into()),
            task: "do work".into(),
            config: fields(json!({"model": {"name": "fixture-model"}})),
            permission: ChildPermission::Inherit,
            background: vec![json!({"role": "user", "content": "child bg"})],
            workspaces: None,
        });
        let parent_v = committed(provider.commit_run_with_delivery(
            RunCommit {
                product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
                run_id: "parent-run", lease: &parent_lease, expected: v, rows: &dispatch_rows,
            },
            ToolDelivery {
                dispatch_source_key: "p-dispatch-spawn",
                action: &create_action,
            },
            RunWriteGuard::unrestricted(),
        ).await.unwrap()).await;
        // Apply CreateSubagent delivery.
        let due = provider.due_deliveries(provider.delivery_scan_boundary().await.unwrap(), None, 5).await.unwrap();
        assert_eq!(due.len(), 1);
        let claim = provider.claim_delivery_candidate(&due[0]).await.unwrap().unwrap();
        assert!(matches!(provider.apply_delivery(&claim, "pump").await.unwrap(), DeliveryEffect::Applied { .. }));

        // Run 1: audience-safe answer card, followed by a tool step and a separate terminal commit.
        let c_lease = provider.acquire_lease(&session, &child, "worker").await.unwrap().unwrap().token;
        let c_open = provider.open_run(&session, &child, "c-run-1", &c_lease).await.unwrap().unwrap();
        let cv = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-1", lease: &c_lease, expected: c_open.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "c1-s1", json!({})),
                row(RunRowKind::ModelCall, "c1-m1", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": private, "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "c1-s1-end", json!({"outcome": "completed"})),
            ],
        }).await.unwrap()).await;
        let first_answer_seq = model_row_seq(&path, &session, &child, "c1-m1");
        assert_eq!(
            read_child_results(&path, &session, &child),
            (Some(private.clone()), Some(first_answer_seq)),
        );
        // Non-candidate tool-calling step must keep both candidates intact.
        let cv = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-1", lease: &c_lease, expected: cv,
            rows: &[
                row(RunRowKind::StepStarted, "c1-s2", json!({})),
                row(RunRowKind::ModelCall, "c1-m2", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "thinking", "tool_calls": [
                        {"id": "ct1", "name": "Read", "arguments": {}},
                    ]},
                })),
                row(RunRowKind::ToolDispatched, "c1-td", json!({"call_id": "ct1", "arguments": {}, "allow_basis": {}})),
                row(RunRowKind::ToolEnded, "c1-te", json!({
                    "call_id": "ct1", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "ct1", "content": "ok", "tool_name": "Read", "is_error": false},
                })),
                row(RunRowKind::StepEnded, "c1-s2-end", json!({"outcome": "completed"})),
            ],
        }).await.unwrap()).await;
        assert_eq!(
            read_child_results(&path, &session, &child),
            (Some(private.clone()), Some(first_answer_seq)),
        );
        // Separate terminal batch (no model.call in terminal batch).
        committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-1", lease: &c_lease, expected: cv,
            rows: &[row(RunRowKind::RunEnded, "c1-end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
            }))],
        }).await.unwrap()).await;
        assert_eq!(
            read_child_results(&path, &session, &child),
            (Some(crate::store::observe::result_preview(&private).to_owned()), Some(first_answer_seq)),
        );
        assert_eq!(pop_result_body(&provider, &path, &session).await, private);

        // Public directory reads only the point-selected card, not private text or Journal.
        deny_journal_reads(&provider).await;
        assert_eq!(public_result_preview(&provider, &session).await, safe);
        allow_all_reads(&provider).await;

        // Close the parent Run, then rebuild the child locator and masked card from Journal.
        committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: MAIN,
            run_id: "parent-run", lease: &parent_lease, expected: parent_v,
            rows: &[row(RunRowKind::RunEnded, "p-end-1", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
            }))],
        }).await.unwrap()).await;
        let target = ArchiveTarget { product: PRODUCT, session_id: &session };
        provider.archive_current(ArchiveSession {
            target, retention_seconds: 120.0, close_active: true, holder: "archiver",
        }, "arch-child").await.unwrap();
        provider.restore_current(target, "rest-child").await.unwrap();
        assert_eq!(
            read_child_results(&path, &session, &child),
            (Some(crate::store::observe::result_preview(&private).to_owned()), Some(first_answer_seq)),
        );

        assert_eq!(public_result_preview(&provider, &session).await, safe);

        // Run 2: Run open clears the locator; a later empty model answer replaces a nonempty one.
        resume_child(&provider, &session, &child, "r2", &config).await;
        let c_lease = provider.acquire_lease(&session, &child, "worker").await.unwrap().unwrap().token;
        let c_open = provider.open_run(&session, &child, "c-run-2", &c_lease).await.unwrap().unwrap();
        assert_eq!(read_child_results(&path, &session, &child), (None, None));
        let cv = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-2", lease: &c_lease, expected: c_open.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "c2-s1", json!({})),
                row(RunRowKind::ModelCall, "c2-m1", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "raw-a", "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "c2-s1-end", json!({"outcome": "completed"})),
            ],
        }).await.unwrap()).await;
        assert_eq!(read_child_results(&path, &session, &child), (Some("raw-a".into()), Some(model_row_seq(&path, &session, &child, "c2-m1"))));
        let cv = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-2", lease: &c_lease, expected: cv,
            rows: &[
                row(RunRowKind::StepStarted, "c2-s2", json!({})),
                row(RunRowKind::ModelCall, "c2-m2", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "", "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "c2-s2-end", json!({"outcome": "completed"})),
            ],
        }).await.unwrap()).await;
        assert_eq!(read_child_results(&path, &session, &child), (Some(String::new()), Some(model_row_seq(&path, &session, &child, "c2-m2"))));
        committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-2", lease: &c_lease, expected: cv,
            rows: &[row(RunRowKind::RunEnded, "c2-end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
            }))],
        }).await.unwrap()).await;
        assert_eq!(read_child_results(&path, &session, &child), (Some(String::new()), Some(model_row_seq(&path, &session, &child, "c2-m2"))));
        assert_eq!(pop_result_body(&provider, &path, &session).await, "");
        assert_eq!(public_result_preview(&provider, &session).await, "");

        // Run 3: the answer in the terminal batch supersedes the earlier candidate.
        resume_child(&provider, &session, &child, "r3", &config).await;
        let c_lease = provider.acquire_lease(&session, &child, "worker").await.unwrap().unwrap().token;
        let c_open = provider.open_run(&session, &child, "c-run-3", &c_lease).await.unwrap().unwrap();
        let cv = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-3", lease: &c_lease, expected: c_open.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "c3-s1", json!({})),
                row(RunRowKind::ModelCall, "c3-m1", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "raw-3a", "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "c3-s1-end", json!({"outcome": "completed"})),
            ],
        }).await.unwrap()).await;
        committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-3", lease: &c_lease, expected: cv,
            rows: &[
                row(RunRowKind::StepStarted, "c3-s2", json!({})),
                row(RunRowKind::ModelCall, "c3-m2", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "raw SECRET 3b", "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "c3-s2-end", json!({"outcome": "completed"})),
                row(RunRowKind::RunEnded, "c3-end", json!({
                    "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"},
                })),
            ],
        }).await.unwrap()).await;
        assert_eq!(read_child_results(&path, &session, &child), (Some("raw SECRET 3b".into()), Some(model_row_seq(&path, &session, &child, "c3-m2"))));
        assert_eq!(pop_result_body(&provider, &path, &session).await, "raw SECRET 3b");

        assert_eq!(public_result_preview(&provider, &session).await, "raw [redacted] 3b");

        // Run 4: failure clears the answer locator but still delivers the private fallback.
        resume_child(&provider, &session, &child, "r4", &config).await;
        let c_lease = provider.acquire_lease(&session, &child, "worker").await.unwrap().unwrap().token;
        let c_open = provider.open_run(&session, &child, "c-run-4", &c_lease).await.unwrap().unwrap();
        let cv = committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-4", lease: &c_lease, expected: c_open.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "c4-s1", json!({})),
                row(RunRowKind::ModelCall, "c4-m1", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "raw-4", "tool_calls": []},
                })),
                row(RunRowKind::StepEnded, "c4-s1-end", json!({"outcome": "completed"})),
            ],
        }).await.unwrap()).await;
        committed(provider.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &session, agent_id: &child,
            run_id: "c-run-4", lease: &c_lease, expected: cv,
            rows: &[row(RunRowKind::RunEnded, "c4-end", json!({
                "outcome": "failed",
                "stop_reason": {"kind": "failed", "text": "boom"},
                "message": {"role": "system-reminder", "kind": "run_failed", "title": "Failed", "content": "boom"},
            }))],
        }).await.unwrap()).await;
        assert_eq!(read_child_results(&path, &session, &child), (None, None));
        assert_eq!(pop_result_body(&provider, &path, &session).await, "raw-4");
        assert_eq!(public_result_preview(&provider, &session).await, "");
    }
}
