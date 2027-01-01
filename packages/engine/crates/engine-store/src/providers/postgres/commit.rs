use serde_json::Value;
use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::PgConnection;
use std::sync::LazyLock;

use crate::bench_sql::{Phase, measure};
use crate::store::{
    ActiveToolCard, DeliveryCommitStore, ReactiveCompaction, ReplayReceipt, RunCommit, RunCommitOutcome,
    RunCommitStore, RunWriteGuard, StoreError, ToolDelivery,
    blocking::approval_config::{FrozenConfigRows, freeze_approvals},
    commit::{
        PreparedRunCommit,
        facts::prepared_run_batch_digest,
        writes::ToolStateWrite,
        projection::{CommitPlan, plan_commit_with_process_registry},
    },
    compaction::facts::reactive_checkpoint,
    delivery::{
        ChildAnswerWrite, ChildDispatchPlan, ChildDispatchSource, ChildResultSource,
        PlannedDelivery, PreparedToolDelivery,
        prepare_tool_delivery,
    },
    journal::JOURNAL_FORMAT_VERSION,
};

use super::{
    PostgresProvider,
    background_process::{advance_process_directory, register_background_process},
    blocking::{BlockColumns, block_columns, validate_approval_names},
    compaction_state::fold_run_usage,
    delivery_facts,
    observe::{
        DirectConfig, InlineCards, InlineChange, Projected, SubagentDetail, TimelineFact, direct_commit_docs, insert_subagent_details,
        project_cards, project_cards_batch, project_text_terminals,
    },
    parent_revision::ParentAdvance,
    run::{AgentState, Target, delete_live_lease, signed},
};

mod group;
mod guard;
use guard::{Guarded, read_commit_guard};
use crate::store::{commit::checkpoint::CheckpointKind, observe::projection::{TextTerminal, tool_group::ToolCardGroup}};
pub(super) mod replay;

impl RunCommitStore for PostgresProvider {
    async fn commit_run(&self, request: RunCommit<'_>) -> Result<RunCommitOutcome, StoreError> {
        self.commit_run_guarded(request, RunWriteGuard::unrestricted())
            .await
    }

    async fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_prepared(PreparedRunCommit::try_from(request)?, guard, None)
            .await
    }

    async fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        self.commit_prepared(
            PreparedRunCommit::try_from(request)?.releasing_lease()?,
            guard,
            None,
        )
        .await
    }

    async fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.confirm_prepared(PreparedRunCommit::try_from(request)?.releasing_lease()?, None)
            .await
    }

    async fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.confirm_prepared(PreparedRunCommit::try_from(request)?, None)
            .await
    }

    async fn confirm_terminal_commit(
        &self,
        request: RunCommit<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.confirm_prepared(PreparedRunCommit::terminal_confirmation(request)?, None)
            .await
    }
}

impl DeliveryCommitStore for PostgresProvider {
    async fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> Result<RunCommitOutcome, StoreError> {
        let (request, delivery) = prepare_tool_delivery(request, delivery)?;
        self.commit_prepared(request, guard, Some(delivery)).await
    }

    async fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        let (request, delivery) = prepare_tool_delivery(request, delivery)?;
        self.confirm_prepared(request, Some(delivery)).await
    }
}

impl PostgresProvider {
    async fn commit_prepared(
        &self,
        request: PreparedRunCommit,
        guard: RunWriteGuard,
        delivery: Option<PreparedToolDelivery>,
    ) -> Result<RunCommitOutcome, StoreError> {
        if let Some(kind) = self.closes.eligible(&request, delivery.as_ref()) {
            return Box::pin(group::commit(self, request, kind, guard, delivery)).await;
        }
        let session_id = request.session_id.clone();
        let masks = self.masks.clone();
        self.write(Some(&session_id), move |connection| {
            Box::pin(async move { commit_run(connection, request, guard, delivery.as_ref(), &masks).await })
        })
        .await
    }

    async fn confirm_prepared(
        &self,
        request: PreparedRunCommit,
        delivery: Option<PreparedToolDelivery>,
    ) -> Result<Option<ReplayReceipt>, StoreError> {
        self.read_snapshot(move |connection| {
            Box::pin(async move { replay::confirm(connection, &request, delivery.as_ref()).await })
        })
        .await
    }
}

pub(super) async fn commit_run(
    connection: &mut PgConnection,
    request: PreparedRunCommit,
    guard: RunWriteGuard,
    delivery: Option<&PreparedToolDelivery>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RunCommitOutcome, StoreError> {
    commit_run_advancing(connection, request, guard, delivery, ParentAdvance::First, masks).await
}

/// [`commit_run`], saying whether an earlier statement of the same transaction has
/// already raised a subagent's parent (SV-10).
pub(super) async fn commit_run_advancing(
    connection: &mut PgConnection,
    mut request: PreparedRunCommit,
    guard: RunWriteGuard,
    delivery: Option<&PreparedToolDelivery>,
    advance: ParentAdvance,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RunCommitOutcome, StoreError> {
    let target = Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    };
    // The session advisory lock stays the previous statement. PostgreSQL fixes
    // a statement's snapshot when the statement starts, so waiting for that
    // lock inside this statement would miss the replay anchor the previous
    // holder just committed (C-02). This statement reads archive, exact replay
    // and the agent head, and locks the lease row before its clock: a holder
    // of that row is waited out before any write. A replay returns the stored
    // receipt and writes nothing. The tail locks the credential again after
    // every write (L-04).
    let mut head = match measure(
        Phase::AgentFence,
        read_commit_guard(connection, target, &request, delivery, masks),
    )
    .await?
    {
        Guarded::Replay(receipt) => return Ok(RunCommitOutcome::AlreadyCommitted { receipt }),
        Guarded::Fresh(state) => state,
    };
    if let Some(step_end) = request.fresh_step_end(head.state.open_model_seq, delivery)? {
        request.rows.insert(0, step_end);
    }
    let plan = plan_fresh(&request, &head.state, None)?;
    let projection_at = head.projection_at;
    let prior = guard.active_tool.as_deref().filter(|card| card.matches(&request, head.state.version));
    let mut journal = prepare_fresh(connection, &request, &mut head, &plan, delivery).await?;
    if journal.state.parent_agent_id.is_none() && delivery.is_none()
        && matches!((crate::store::commit::checkpoint::classify(&request, None), prior),
            (Some(CheckpointKind::ToolDispatch), None) | (Some(CheckpointKind::ToolClose), Some(_)))
        && plan.delta.workspaces.is_none() && plan.rows.iter().all(|r| r.background_process.is_none())
    {
        let state = journal.state;
        let mask = masks.for_commit(
            &state.product_id, target.session_id, target.agent_id,
            crate::store::step_mask::MaskConfig::read(state.config.as_deref(), state.config_seq),
        );
        let occurred_at = projection_at.ok_or(StoreError::InconsistentState)?;
        journal.inline = InlineCards::plan(&request, &plan, occurred_at, mask, prior)?;
    }
    let receipt = write_one(connection, journal, advance, &guard).await?;
    finish_fresh(connection, &request, delivery, masks, &head, plan, receipt, prior, None).await
}

// Both single and grouped commits fold the same locked state and project
// the same confirmed writes. The SQL adapter only packs independent scopes.
fn plan_fresh<'a>(
    request: &'a PreparedRunCommit, state: &AgentState, kind: Option<CheckpointKind>,
) -> Result<CommitPlan<'a>, StoreError> {
    if state.product_id != request.product_id {
        return Err(StoreError::Forbidden);
    }
    state.require_active(&request.run_id)?;
    let previous = state.version;
    if request.expected.journal_seq != previous.journal_seq
        || request.expected.revision > previous.revision
    {
        return Err(StoreError::RequestConflict);
    }
    if state.pending_manual_compaction {
        return Err(StoreError::PendingManualCompaction);
    }
    if let Some(kind) = kind {
        let mut plan = kind.plan_locked_member(
            request,
            previous,
            state.journal_head,
            state.step,
            state.open_pointers()?,
            state.last_step_end_seq,
        )?;
        plan.fold_metrics(state.model_metrics.as_deref(), &request.run_id)?;
        return Ok(plan);
    }
    let mut plan = plan_commit_with_process_registry(
        previous,
        // Number from the session's allocation position, not from this
        // subject's own upper bound: another subject of the same session may
        // have taken positions above `previous.journal_seq` (S-05 shared
        // session sequence). `batch_range` accepts the gap.
        state.journal_head,
        state.step,
        state.open_pointers()?,
        state.last_step_end_seq,
        &request.rows,
        true,
    )?;
    plan.fold_metrics(state.model_metrics.as_deref(), &request.run_id)?;
    plan.record_tool_state(&request.run_id)?;
    Ok(plan)
}

async fn prepare_fresh<'a>(
    connection: &mut PgConnection, request: &'a PreparedRunCommit,
    head: &'a mut guard::FreshHead, plan: &'a CommitPlan<'a>, delivery: Option<&'a PreparedToolDelivery>,
) -> Result<JournalWrite<'a>, StoreError> {
    let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
    let overflow_step = reactive_checkpoint(&request.rows, ReactiveCompaction::None)?
        .then(|| signed(plan.step)).transpose()?;
    // W10. Use configuration already carried by the guard, including for
    // child dispatch. Otherwise the meter keeps its existing read path.
    let usage_config = head.usage_config.as_deref().or(head.state.config.as_deref());
    prepare_journal(connection, target, &request.run_id, &head.state, plan,
        head.unused_call.as_deref(), head.tool_sources.as_deref(), overflow_step, delivery, usage_config,
        head.result_source.take()).await
}

async fn finish_fresh(
    connection: &mut PgConnection,
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
    masks: &crate::store::step_mask::MaskState,
    head: &guard::FreshHead,
    mut plan: CommitPlan<'_>,
    receipt: JournalReceipt,
    prior: Option<&ActiveToolCard>,
    mut group: Option<(CheckpointKind, &mut group::Pending)>,
) -> Result<RunCommitOutcome, StoreError> {
    let state = &head.state;
    let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
    let previous = state.version;
    // C-03: a main agent's text-only final batch may carry its public documents
    // out of this transaction. A subagent's reach the watcher through the
    // authorized reader, which owns its scope.
    let text_close = request.closes_text_step();
    let direct_candidate = group.is_none()
        && state.parent_agent_id.is_none()
        && request.direct_observation_candidate(delivery.is_some());
    let parent_revision = receipt.parent_revision.map(|revision| {
        Ok::<_, StoreError>(crate::store::observe::docs::ParentRevision {
            agent_id: state.parent_agent_id.clone().ok_or(StoreError::InconsistentState)?,
            revision,
        })
    }).transpose()?;
    let written = {
        let (tool_group, terminal_group, detail_group, child_dispatch_group, child_results) = match group.as_mut() {
            Some((kind, pending)) => (
                kind.uses_tool_card_group().then_some((*kind, &mut pending.cards)),
                kind.terminal().then_some(&mut pending.terminals),
                Some(&mut pending.details),
                (*kind == CheckpointKind::ChildDispatch).then_some(&mut pending.child_dispatches),
                kind.terminal().then_some(&mut pending.child_results),
            ),
            None => (None, None, None, None, None),
        };
        project_batch(
            connection, target, &request.run_id, state, &plan, receipt,
            BatchWrite {
                tool_group, terminal_group, detail_group, child_results, delivery, text_close, direct_candidate, defer_receipt: true, masks,
                projection_request: Some(request),
                prior,
                child_dispatch: head.child_dispatch_source(target).map(|source| (source, child_dispatch_group)),
            },
        ).await?
    };
    plan.delta.context_used = written.context_used;
    plan.delta.context_archive_seq = plan.context_archive_seq()?.map(|seq| seq as u64);
    plan.delta.occurred_at = written.occurred_at;
    plan.stamp_messages(written.occurred_at);
    plan.delta.result_delivery_queued = written.result_delivery_queued;
    plan.delta.session_became_idle = written.session_became_idle;
    plan.delta.process_directory_revision = written.process_directory_revision;
    // Grouped checkpoints wrote their validated puts alongside the journal.
    // Ordinary commits can also delete keys and must apply changes in order.
    if group.is_none() {
        super::tool_state::apply(
            connection,
            &state.product_id,
            target.session_id,
            target.agent_id,
            &plan.delta.tool_state,
        )
        .await?;
    }
    if let Some(workspaces) = &plan.delta.workspaces {
        let raw: String = sqlx_core::query_scalar::query_scalar(
            "SELECT config FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
        ).bind(target.session_id).bind(target.agent_id).bind(&state.product_id).fetch_one(&mut *connection).await
            .map_err(StoreError::backend)?;
        let config = workspaces.apply_to_text(&raw)?;
        query("UPDATE view_agent SET config = $3 WHERE session_id = $1 AND agent_id = $2 AND product_id = $4")
            .bind(target.session_id).bind(target.agent_id).bind(config).bind(&state.product_id).execute(&mut *connection).await
            .map_err(StoreError::backend)?;
    }
    // Reuse a complete projection from the writes. An incomplete document is
    // read by the authorized publisher only when a subscriber needs it.
    plan.delta.observation = if direct_candidate && plan.delta.workspaces.is_none() {
        let (from, to) = (signed(previous.revision), signed(plan.version.revision));
        match (from, to) {
            (Ok(from), Ok(to)) => direct_commit_docs(
                target.session_id, target.agent_id, from, to, &written.projected,
                head.state.config.as_deref(),
            ),
            _ => None,
        }
    } else {
        None
    };
    plan.delta.active_tool = written.projected.active_tool;
    let last = plan.rows.last().ok_or(StoreError::InconsistentState)?;
    let digest = prepared_run_batch_digest(plan.rows.iter().map(|row| row.draft), delivery);
    let preceding = (previous.journal_seq != 0).then_some(previous.journal_seq);
    let lease_remaining_seconds = measure(Phase::FinalFence, async {
        if let Some((kind, pending)) = group {
            // plan_locked_member already checked the member's tail against the group.
            if delivery.is_some() != (kind == CheckpointKind::ChildDispatch) {
                return Err(StoreError::InconsistentState);
            }
            pending.seals.push(group::Seal {
                first_seq: plan.first_seq, version: plan.version, preceding, digest,
                has_hook_notices: head.has_hook_notices,
            });
            Ok(None)
        } else if request.tail().releases_lease() {
            if let Some(run_id) = request.retired_hook_run().filter(|_| head.has_hook_notices) {
                query("DELETE FROM inbox WHERE session_id=$1 AND agent_id=$2 AND hook_run_id=$3 AND product_id=$4")
                    .bind(target.session_id).bind(target.agent_id).bind(run_id)
                    .bind(&state.product_id)
                    .execute(&mut *connection).await.map_err(StoreError::backend)?;
            }
            replay::record(
                connection, &state.product_id, target, &last.draft.source_key, plan.version,
                plan.first_seq, preceding, &digest,
            ).await?;
            // The guarded DELETE is the final check on suspension and Run end.
            delete_live_lease(connection, target, &request.lease).await.map(|_| None::<f64>)
        } else {
            replay::seal(
                connection, &state.product_id, target, &last.draft.source_key, plan.version,
                plan.first_seq, preceding, &digest, &request.lease,
            ).await.map(Some)
        }
    })
    .await?;
    // For a single commit the final credential check is complete. The outer
    // transaction has not sent COMMIT yet.
    #[cfg(feature = "exact-fault-hooks")]
    if state.parent_agent_id.is_none()
        && let Some(cut) = crate::exact_fault::commit_cut(
            text_close,
            request.rows.iter().any(|row| row.kind == crate::store::RunRowKind::ModelCall)
                && request.rows.iter().any(|row| row.kind == crate::store::RunRowKind::ToolDispatched),
            request.tail() == crate::store::commit::CommitTail::Suspend,
        )
    {
        crate::exact_fault::pause(cut, target.session_id, target.agent_id);
    }
    // Internal test fixture (`exact-fault-hooks`): the batch carrying the
    // environment boundary notice has written its row and re-checked the
    // lease inside this transaction; COMMIT has not been issued. The notice
    // never shares a transaction with a text close, a dispatch or a lease
    // release, so it cannot reach the gate above.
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
    Ok(RunCommitOutcome::Committed {
        previous,
        version: plan.version,
        delta: plan.delta,
        // Only continuing batches return remaining time after the final
        // write. Suspension and Run end both delete the credential (L-04/05).
        lease_remaining_seconds,
        parent_revision,
        // No commit transaction reads the product auth columns; the receipt
        // never adds a query for them.
        product_auth: None,
    })
}

async fn ensure_unused_calls(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    calls: &[&str],
) -> Result<(), StoreError> {
    if calls.is_empty() {
        return Ok(());
    }
    let exists: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM tool_result_identity WHERE product_id = $1 AND session_id = $2
                        AND agent_id = $3 AND call_id = ANY($4))",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(calls)
    .fetch_one(connection)
    .await
    .map_err(StoreError::backend)?;
    if exists {
        Err(StoreError::RequestConflict)
    } else {
        Ok(())
    }
}

/// Append a plan derived from the agent row locked by the current session
/// transaction. Its caller fences the worker lease or authorizes a free resolve.
pub(super) async fn write_batch(
    connection: &mut PgConnection,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    plan: &CommitPlan<'_>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<WrittenBatch, StoreError> {
    let source = if plan.terminal.is_some() && state.parent_agent_id.is_some() {
        Some(guard::read_result_source(
            connection, target, &state.product_id, run_id, plan.subagent_answer().is_none(),
        ).await?)
    } else {
        None
    };
    let journal = prepare_journal(connection, target, run_id, state, plan, None, None, None, None, state.config.as_deref(), source).await?;
    let receipt = write_one(connection, journal, ParentAdvance::First, &RunWriteGuard::unrestricted()).await?;
    project_batch(
        connection, target, run_id, state, plan, receipt,
        BatchWrite {
            tool_group: None,
            terminal_group: None,
            detail_group: None,
            child_dispatch: None,
            child_results: None,
            delivery: None,
            text_close: false,
            direct_candidate: false,
            defer_receipt: false,
            projection_request: None,
            prior: None,
            masks,
        },
    )
    .await
}

pub(super) struct WrittenBatch {
    context_used: Option<u64>,
    occurred_at: f64,
    pub(super) result_delivery_queued: bool,
    pub(super) session_became_idle: bool,
    process_directory_revision: Option<i64>,
    /// What the timeline projection stored, and the agent row the direct read
    /// carried. Only a direct publication candidate fills the latter.
    projected: Projected,
}

struct BatchWrite<'a> {
    projection_request: Option<&'a PreparedRunCommit>,
    prior: Option<&'a ActiveToolCard>,
    tool_group: Option<(CheckpointKind, &'a mut ToolCardGroup)>,
    terminal_group: Option<&'a mut Vec<TextTerminal>>,
    /// Owned common rows can outlive each member's plan, but never its SQL transaction.
    detail_group: Option<&'a mut Vec<SubagentDetail>>,
    child_dispatch: Option<(ChildDispatchSource<'a>, Option<&'a mut Vec<ChildDispatchPlan>>)>,
    child_results: Option<&'a mut Vec<PlannedDelivery>>,
    delivery: Option<&'a PreparedToolDelivery>,
    /// The commit tail writes the receipt after every other write. Stop and
    /// block settlement still record it here, then check the credential themselves.
    defer_receipt: bool,
    /// Text-only closes use the same card plan with or without a direct receipt.
    text_close: bool,
    direct_candidate: bool,
    /// CF-30: the provider's mask state for the cards this batch projects.
    masks: &'a crate::store::step_mask::MaskState,
}

/// Compact JSON escapes literal tabs inside strings and emits no whitespace.
/// Only the raw timestamp slot can contain one, never an argument or key.
pub(super) fn journal_clock_message(message: &Value) -> Result<String, StoreError> {
    use serde::{Serialize, Serializer, ser::SerializeMap};
    use crate::store::commit::projection::uses_context_clock;
    static CLOCK: LazyLock<Box<serde_json::value::RawValue>> = LazyLock::new(||
        serde_json::value::RawValue::from_string("[\t]".into()).expect("valid clock slot"));
    struct Context<'a> {
        value: &'a Value,
        nested: bool,
    }
    impl Serialize for Context<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let Some(object) = self.value.as_object() else { return self.value.serialize(serializer) };
            let stamp = uses_context_clock(self.value, self.nested);
            let mut map = serializer.serialize_map(None)?;
            for (key, value) in object {
                if stamp && key == "timestamp" {
                    map.serialize_entry(key, &*CLOCK)?;
                } else if !self.nested && key == "system_reminders" && let Some(items) = value.as_array() {
                    let reminders: Vec<_> = items.iter().map(|value| Context { value, nested: true }).collect();
                    map.serialize_entry(key, &reminders)?;
                } else {
                    map.serialize_entry(key, value)?;
                }
            }
            if stamp && !object.contains_key("timestamp") {
                map.serialize_entry("timestamp", &*CLOCK)?;
            }
            map.end()
        }
    }
    serde_json::to_string(&Context { value: message, nested: false }).map_err(StoreError::backend)
}

/// Move the session allocation position on the main agent's row to `head`,
/// which must not go backwards. Compare-and-set on the previous position: the
/// row is already locked by `lock_agent` for this transaction, so a mismatch
/// here is a corrupt state, not a race to retry.
pub(super) async fn advance_journal_head(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    previous: u64,
    head: u64,
) -> Result<(), StoreError> {
    move_journal_head(
        connection,
        product_id,
        session_id,
        previous,
        head,
        None,
        &[],
    )
    .await
}

pub(super) async fn move_journal_head(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    previous: u64,
    head: u64,
    agent_id: Option<&str>,
    context: &[(i64, i64, String, String)],
) -> Result<(), StoreError> {
    if head < previous {
        return Err(StoreError::InconsistentState);
    }
    let (moved, inserted): (i64, i64) = query_as(
        "WITH moved AS (
            UPDATE view_agent SET journal_head = $4
            WHERE product_id = $1 AND session_id = $2
              AND parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = $3
            RETURNING 1
        ), inserted AS (
            INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message)
            SELECT $1, $2, $5, x.seq, x.idx, x.entry_key, x.seq, x.message
            FROM unnest($6::bigint[], $7::bigint[], $8::text[], $9::text[])
                 AS x(seq, idx, entry_key, message)
            CROSS JOIN moved
            RETURNING 1
        )
        SELECT (SELECT count(*) FROM moved), (SELECT count(*) FROM inserted)",
    )
    .bind(product_id)
    .bind(session_id)
    .bind(signed(previous)?)
    .bind(signed(head)?)
    .bind(agent_id)
    .bind(context.iter().map(|(seq, _, _, _)| *seq).collect::<Vec<_>>())
    .bind(context.iter().map(|(_, idx, _, _)| *idx).collect::<Vec<_>>())
    .bind(context.iter().map(|(_, _, key, _)| key.as_str()).collect::<Vec<_>>())
    .bind(context.iter().map(|(_, _, _, message)| message.as_str()).collect::<Vec<_>>())
    .fetch_one(&mut *connection)
    .await
    .map_err(StoreError::backend)?;
    if moved != 1 || usize::try_from(inserted).ok() != Some(context.len()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

struct JournalWrite<'a> {
    inline: Option<InlineCards>,
    target: Target<'a>,
    run_id: &'a str,
    state: &'a AgentState,
    plan: &'a CommitPlan<'a>,
    delivery: Option<&'a PreparedToolDelivery>,
    transport: (bool, Option<String>),
    context_used: Option<u64>,
    archive_seq: Option<i64>,
    overflow_step: Option<i64>,
    environment_notice_step: Option<i64>,
    changes_blocks: bool,
    blocks: BlockColumns,
    tools: Option<String>,
    catalogue: crate::store::tool_sources::CatalogueCommit,
    frozen: FrozenConfigRows,
    recovery: crate::store::commit::writes::RecoveryWrites<'a, 'a>,
    answer: Option<ChildAnswerWrite<'a>>,
}

struct JournalReceipt {
    inline: Option<Projected>,
    parent_revision: Option<i64>,
    occurred_at: f64,
    context_used: Option<u64>,
    session_became_idle: bool,
    child_result: Option<PlannedDelivery>,
}

async fn prepare_journal<'a>(
    connection: &mut PgConnection,
    target: Target<'a>,
    run_id: &'a str,
    state: &'a AgentState,
    plan: &'a CommitPlan<'a>,
    unused_call: Option<&str>,
    tool_sources: Option<&str>,
    overflow_step: Option<i64>,
    delivery: Option<&'a PreparedToolDelivery>,
    // The configuration the context meter folds with when its rows need the
    // model's input shape. `None` leaves the meter to read the column itself.
    usage_config: Option<&str>,
    result_source: Option<ChildResultSource>,
) -> Result<JournalWrite<'a>, StoreError> {
    validate_approval_names(connection, target, state, run_id, plan).await?;
    let transport = plan.transport_update(run_id)?.into_columns();
    ensure_unused_calls(connection, target, &state.product_id, plan.unchecked_calls(unused_call)).await?;
    let context_used = fold_run_usage(
        connection,
        target,
        &state.product_id,
        state.context_used,
        usage_config,
        &plan.rows,
    )
    .await?;
    let open = plan.open.as_ref();
    let recovery = plan.recovery_writes(state.open_model_seq.is_some(), state.last_step_end_seq);
    let frozen = if recovery.freeze_approvals {
        let source = query_as(
            "SELECT config_seq, config, source_principal FROM view_agent
             WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
        )
        .bind(&state.product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
        freeze_approvals(plan, |seq| recovery.retained.contains_key(&seq), source)?
    } else {
        FrozenConfigRows::new()
    };
    let environment_notice_step = plan.environment_notice_step(state.step, state.environment_notice_step);
    let changes_blocks = plan.rows.iter().any(|row| row.draft.kind.is_block());
    let blocks = if changes_blocks {
        block_columns(open)?
    } else {
        BlockColumns::default()
    };
    if plan.version.journal_seq < state.journal_head {
        return Err(StoreError::InconsistentState);
    }
    Ok(JournalWrite {
        inline: None,
        target, run_id, state, plan, delivery, transport, context_used,
        archive_seq: plan.context_archive_seq()?, overflow_step,
        environment_notice_step: environment_notice_step.map(signed).transpose()?,
        changes_blocks, blocks, tools: open.map(|open| open.encode_tools()),
        catalogue: plan.catalogue(tool_sources, state.config.as_deref(), state.mcp_config_source)?,
        frozen, recovery,
        answer: plan.child_answer_write(
            &state.product_id, target.session_id, target.agent_id, state.parent_agent_id.as_deref(), result_source,
        )?,
    })
}

async fn write_one(
    connection: &mut PgConnection, journal: JournalWrite<'_>, advance: ParentAdvance, guard: &RunWriteGuard,
) -> Result<JournalReceipt, StoreError> {
    write_journals(connection, &mut [journal], &[], advance, || guard.check()).await?
        .pop().ok_or(StoreError::InconsistentState)
}

async fn project_batch(
    connection: &mut PgConnection,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    plan: &CommitPlan<'_>,
    JournalReceipt { occurred_at, context_used, session_became_idle, child_result, inline, .. }: JournalReceipt,
    BatchWrite {
        projection_request, prior,
        tool_group, terminal_group, detail_group, mut child_dispatch, child_results, delivery, text_close, direct_candidate, defer_receipt, masks,
    }: BatchWrite<'_>,
) -> Result<WrittenBatch, StoreError> {
    let previous = state.version;
    let declared_main = state.parent_agent_id.is_none();
    let terminal = plan.terminal.as_ref();
    if let Some(projected) = inline {
        if !declared_main || !direct_candidate || !defer_receipt || terminal.is_some()
            || delivery.is_some() || child_result.is_some() || tool_group.is_some()
        {
            return Err(StoreError::InconsistentState);
        }
        return Ok(WrittenBatch {
            projected, context_used, occurred_at, session_became_idle,
            result_delivery_queued: false, process_directory_revision: None,
        });
    }
    if !defer_receipt {
        let last = plan.rows.last().ok_or(StoreError::InconsistentState)?;
        let batch_digest = prepared_run_batch_digest(plan.rows.iter().map(|row| row.draft), delivery);
        replay::record(
            connection,
            &state.product_id,
            target,
            &last.draft.source_key,
            plan.version,
            plan.first_seq,
            (previous.journal_seq != 0).then_some(previous.journal_seq),
            &batch_digest,
        )
        .await?;
    }
    let mut projected = Projected::default();
    let mut details = Vec::new();
    let mut process_directory_rev = None;
    let mut batch_facts = Vec::new();
    let mut masking = masks.for_commit(
        &state.product_id, target.session_id, target.agent_id,
        crate::store::step_mask::MaskConfig::read(state.config.as_deref(), state.config_seq),
    );
    for row in &plan.rows {
        if let Some(delivery) =
            delivery.filter(|delivery| delivery.source_key == row.draft.source_key)
        {
            delivery_facts::record_dispatch(
                connection, target, &state.product_id, row.seq, signed(plan.version.revision)?,
                delivery, child_dispatch.take(),
            ).await?;
        }
        if let Some(process) = row.background_process {
            let start = process.registration(&state.product_id, target.session_id, target.agent_id);
            let directory_rev = match process_directory_rev {
                Some(rev) => rev,
                None => {
                    let rev =
                        advance_process_directory(connection, &state.product_id, target.session_id)
                            .await?;
                    process_directory_rev = Some(rev);
                    rev
                }
            };
            register_background_process(
                connection,
                &start,
                signed(row.seq)?,
                occurred_at,
                directory_rev,
            )
            .await?;
        }
        let mask = masking.for_fact(row.draft.kind.name())?;
        measure(Phase::TimelineProjection, async {
            let fact = TimelineFact {
                session_id: target.session_id,
                agent_id: target.agent_id,
                seq: row.seq,
                rev: plan.version.revision,
                run_id: Some(run_id),
                step: row.step,
                kind: row.draft.kind.name(),
                content: row.projected_content(),
                occurred_at,
            };
            if !declared_main && let Some(detail) = SubagentDetail::project(fact, mask.as_ref())? {
                details.push(detail);
            }
            if text_close || terminal.is_none() {
                batch_facts.push((fact, mask));
            } else {
                project_cards(connection, &state.product_id, fact, mask.as_ref()).await?;
            }
            Ok::<_, StoreError>(())
        })
        .await?;
    }
    if let Some((kind, cards)) = tool_group {
        cards.push(&state.product_id, kind, &batch_facts)?;
    } else if text_close {
        let member = TextTerminal::plan(&batch_facts, declared_main)?;
        if let Some(group) = terminal_group {
            group.push(member);
        } else {
            projected = measure(Phase::TimelineProjection, project_text_terminals(
                connection, &state.product_id, vec![member], direct_candidate.then_some(DirectConfig::Returned),
            )).await?.pop().unwrap_or_default();
        }
    } else if !batch_facts.is_empty() {
        projected = measure(
            Phase::TimelineProjection,
            project_cards_batch(connection, &state.product_id, &batch_facts,
                direct_candidate && plan.delta.workspaces.is_none(), projection_request, prior),
        ).await?;
    }
    if let Some(pending) = detail_group {
        pending.extend(details);
    } else {
        measure(Phase::TimelineProjection,
            insert_subagent_details(connection, &state.product_id, &details)).await?;
    }
    let result_delivery_queued = child_result.is_some();
    if let Some(result) = child_result {
        if let Some(pending) = child_results {
            pending.push(result);
        } else {
            super::delivery::insert_planned(connection, &[&result]).await?;
        }
    }
    Ok(WrittenBatch {
        context_used,
        occurred_at,
        result_delivery_queued,
        session_became_idle,
        process_directory_revision: process_directory_rev,
        projected,
    })
}

// The shared queue guarantees disjoint sessions of a single product. Carry
// an ordinal with each fact: two sessions may have identical seq and source
// keys. Only the paired session's rows can satisfy its write counts.
async fn write_journals(
    connection: &mut PgConnection,
    writes: &mut [JournalWrite<'_>],
    tool_puts: &[ToolStateWrite<'_>],
    advance: ParentAdvance,
    check: impl FnOnce() -> Result<(), StoreError>,
) -> Result<Vec<JournalReceipt>, StoreError> {
    let product = &writes.first().ok_or(StoreError::InconsistentState)?.state.product_id;
    let mut facts = Vec::new();
    let mut context = Vec::new();
    let mut context_counts = Vec::with_capacity(writes.len());
    for (index, write) in writes.iter().enumerate() {
        if write.state.product_id != *product || (index > 0 && writes[index - 1].target.session_id >= write.target.session_id) {
            return Err(StoreError::InconsistentState);
        }
        let slot = index as i64 + 1;
        let start = context.len();
        let plan = write.plan;
        for row in &plan.rows {
            let fact = row.journal_fact(plan.first_seq, plan.version, &write.catalogue.facts);
            facts.push((slot, signed(row.seq)?, fact.step.map(signed).transpose()?, fact,
                write.recovery.retained.contains_key(&row.seq), write.frozen.get(&row.seq)));
            for entry in row.context_writes() {
                context.push((slot, signed(entry.coordinate.seq)?, signed(entry.coordinate.idx)?,
                    entry.key, journal_clock_message(entry.message)?));
            }
        }
        context_counts.push(context.len() - start);
    }
    // Keep large fact and message bodies as text, without a JSON round trip.
    // PG zips equal-length arrays; all columns of a relation use the same slice.
    let parents: Vec<_> = writes.iter().map(|w| {
        w.state.parent_agent_id.as_deref().filter(|_| {
            advance.should_raise(w.state.version, w.plan.version)
        })
    }).collect();
    let inline = writes[0].inline.as_ref();
    if writes.len() > 1 && writes.iter().any(|write| write.inline.is_some()) {
        return Err(StoreError::InconsistentState);
    }
    let (sql, config) = match inline.map(|cards| &cards.change) {
        // This single main-agent dispatch does not update config. Only a
        // complete value from the locked head can replace the written copy;
        // a missing guard value says nothing about the stored declaration.
        Some(InlineChange::Insert)
            if writes[0].state.config.is_some() && writes[0].plan.delta.workspaces.is_none() =>
        {
            (&*WRITE_DISPATCH_LOCKED_CONFIG, DirectConfig::Locked)
        }
        Some(InlineChange::Insert) => (&*WRITE_DISPATCH, DirectConfig::Returned),
        Some(InlineChange::Amend { .. }) => (&*WRITE_TOOL_CLOSE, DirectConfig::Returned),
        None => (&*WRITE_BATCH, DirectConfig::Returned),
    };
    let mut statement = query(sql)
        .bind(product)
        .bind(JOURNAL_FORMAT_VERSION)
        .bind(writes.iter().map(|w| w.target.session_id).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.target.agent_id).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.run_id).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| signed(w.plan.first_seq)).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| signed(w.plan.version.journal_seq)).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| signed(w.plan.version.revision)).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| signed(w.plan.step)).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| w.plan.open.as_ref().map(|o| signed(o.model_seq)).transpose()).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| w.plan.open.as_ref().map(|o| o.outcome.as_str())).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.tools.as_deref()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.plan.last_step_end.map(signed).transpose()).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| w.plan.version.revision != w.state.version.revision).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.plan.terminal.as_ref().map(|t| t.outcome)).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.plan.terminal.as_ref().map(|t| t.reason_text())).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.transport.0).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.transport.1.as_deref()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.context_used.map(signed).transpose()).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| w.changes_blocks).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.blocks.blocks.as_deref()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.blocks.deadline).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.blocks.inbox_wait).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.overflow_step).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.delivery.map(|d| d.source_key.as_str())).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.delivery.map(|d| d.digest.as_str())).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.plan.rows.iter().any(|r| r.background_process.is_some())).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.catalogue.projection.as_deref()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.environment_notice_step).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.recovery.retire_previous).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| signed(w.state.journal_head)).collect::<Result<Vec<_>, _>>()?)
        .bind(writes.iter().map(|w| w.state.parent_agent_id.is_none()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.archive_seq).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.0).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.1).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.2).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.3.kind).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.3.source_key).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.3.content).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.3.digest).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.3.call_id).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.4).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.5.map(|f| f.0.as_str())).collect::<Vec<_>>())
        .bind(facts.iter().map(|r| r.5.map(|f| f.1.as_str())).collect::<Vec<_>>())
        .bind(context.iter().map(|r| r.0).collect::<Vec<_>>())
        .bind(context.iter().map(|r| r.1).collect::<Vec<_>>())
        .bind(context.iter().map(|r| r.2).collect::<Vec<_>>())
        .bind(context.iter().map(|r| r.3.as_str()).collect::<Vec<_>>())
        .bind(context.iter().map(|r| r.4.as_str()).collect::<Vec<_>>())
        .bind(tool_puts.iter().map(|r| r.session_id).collect::<Vec<_>>())
        .bind(tool_puts.iter().map(|r| r.agent_id).collect::<Vec<_>>())
        .bind(tool_puts.iter().map(|r| r.key).collect::<Vec<_>>())
        .bind(tool_puts.iter().map(|r| r.value.as_str()).collect::<Vec<_>>())
        .bind(tool_puts.iter().map(|r| r.updated_run).collect::<Vec<_>>())
        .bind(tool_puts.iter().map(|r| r.updated_step).collect::<Vec<_>>())
        .bind(&parents)
        .bind(writes.iter().map(|w| w.answer.is_some()).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.answer.as_ref().and_then(|a| a.text.as_deref()).map(str::as_bytes)).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.answer.as_ref().and_then(|a| a.answer_seq)).collect::<Vec<_>>())
        .bind(writes.iter().map(|w| w.plan.model_metrics.as_deref()).collect::<Vec<_>>());
    if let Some(cards) = inline {
        statement = statement.bind(&cards.encoded).bind(cards.occurred_at);
        if let InlineChange::Amend { expected } = &cards.change {
            statement = statement.bind(expected);
        }
    }
    check()?;
    let rows = measure(Phase::JournalBatch, statement.fetch_all(connection)).await.map_err(StoreError::backend)?;
    if rows.len() != writes.len() { return Err(StoreError::InconsistentState); }
    let mut receipts = Vec::with_capacity(writes.len());
    type Counts = (i64, i64, i64, i64, f64, bool, i64, i64, Option<i64>);
    for (index, row) in rows.into_iter().enumerate() {
        let (slot, recorded, recovery, revised, occurred_at, idle, moved, contexts, parent_revision) =
            Counts::from_row(&row).map_err(StoreError::backend)?;
        let write = &mut writes[index];
        if slot != index as i64 + 1 { return Err(StoreError::InconsistentState); }
        if usize::try_from(recorded).ok() != Some(write.plan.rows.len())
            || (write.overflow_step.is_some() && revised == 0)
        {
            return Err(StoreError::RequestConflict);
        }
        if usize::try_from(recovery).ok() != Some(write.recovery.new_rows.len()) || revised != 1
            || moved != i64::from(write.state.parent_agent_id.is_some())
            || parent_revision.is_some() != parents[index].is_some()
            || usize::try_from(contexts).ok() != Some(context_counts[index])
        {
            return Err(StoreError::InconsistentState);
        }
        receipts.push(JournalReceipt {
            inline: write.inline.take().map(|cards| cards.confirm(row, config)).transpose()?,
            parent_revision, occurred_at, context_used: write.context_used, session_became_idle: idle,
            child_result: write.answer.take().and_then(|answer| answer.delivery),
        });
    }
    Ok(receipts)
}

// Keep the product in each materialized key. A constant product predicate
// lets a plan scan every session of that product before joining the batch,
// especially on a freshly populated table without column statistics.
pub(super) static WRITE_BATCH: LazyLock<String> = LazyLock::new(|| journal_sql(None, DirectConfig::Returned));
static WRITE_DISPATCH: LazyLock<String> = LazyLock::new(|| journal_sql(Some(INSERT_CARDS), DirectConfig::Returned));
static WRITE_DISPATCH_LOCKED_CONFIG: LazyLock<String> = LazyLock::new(|| journal_sql(Some(INSERT_CARDS), DirectConfig::Locked));
static WRITE_TOOL_CLOSE: LazyLock<String> = LazyLock::new(|| journal_sql(Some(AMEND_CARD), DirectConfig::Returned));

const INSERT_CARDS: &str = "
    INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key,
        last_seq, rev, run_id, step, kind, request_id, payload, completed)
    SELECT a.product_id, a.session_id, a.agent_id, p.seq, p.idx, p.entry_key,
        p.last_seq, p.rev, p.run_id, p.step, p.kind, p.request_id, p.payload, false
    FROM revised a CROSS JOIN patch p RETURNING 1";

const AMEND_CARD: &str = "
    UPDATE view_timeline AS t SET last_seq=p.last_seq, rev=p.rev, kind=p.kind, payload=p.payload
    FROM revised a CROSS JOIN patch p
    WHERE t.product_id=a.product_id AND t.session_id=a.session_id AND t.agent_id=a.agent_id
      AND t.seq=p.seq AND t.idx=p.idx AND t.entry_key=p.entry_key AND t.run_id=p.run_id
      AND t.last_seq=p.previous_last_seq AND t.payload=$63
    RETURNING 1";

fn journal_sql(cards: Option<&'static str>, config: DirectConfig) -> String {
    let mut sql = String::from("WITH clock AS MATERIALIZED (\n    SELECT ");
    // Only an inline projection uses the sample taken after locking its
    // agent. The credential check still takes a new clock after every write.
    sql.push_str(if cards.is_some() { "$62" } else { "EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())" });
    sql.push_str("::double precision AS now
), heads AS MATERIALIZED (
    SELECT $1::text AS owner_id, input.* FROM unnest(
        $3::text[], $4::text[], $5::text[], $6::bigint[], $7::bigint[],
        $8::bigint[], $9::bigint[], $10::bigint[], $11::text[], $12::text[],
        $13::bigint[], $14::boolean[], $15::text[], $16::text[], $17::boolean[],
        $18::text[], $19::bigint[], $20::boolean[], $21::text[], $22::double precision[],
        $23::boolean[], $24::bigint[], $25::text[], $26::text[], $27::boolean[],
        $28::text[], $29::bigint[], $30::boolean[], $31::bigint[], $32::boolean[],
        $33::bigint[], $56::text[], $57::boolean[], $58::bytea[], $59::bigint[], $60::text[]
    ) WITH ORDINALITY AS input(
        sid, aid, rid, first_seq, last_seq, revision,
        next_step, model_seq, model_outcome, tools, last_end, changed,
        outcome, reason, set_transport, transport, meter, set_blocks,
        pending_blocks, deadline, inbox_wait, overflow, dispatch_key, dispatch_digest,
        processes, catalogue, notice, retire, previous_head, is_main,
        archive_seq, parent_to_raise, set_answer, answer_body, answer_locator, metrics, slot
    )
), draft AS MATERIALIZED (
    SELECT * FROM unnest(
        $34::bigint[], $35::bigint[], $36::bigint[], $37::text[], $38::text[], $39::text[],
        $40::text[], $41::text[], $42::boolean[], $43::text[], $44::text[]
    ) AS x(slot, seq, step, kind, source_key, content, digest, call_id, retained, approval_config, approval_config_digest)
), recorded AS (
    INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
                         format_version, content, content_digest, call_id, commit_first_seq,
                         commit_revision, delivery_digest, product_id)
    SELECT h.sid, h.aid, seq, kind, h.rid, step, source_key, now, $2, content, digest, call_id,
           CASE WHEN seq = h.last_seq THEN h.first_seq::bigint END, CASE WHEN seq = h.last_seq THEN h.revision::bigint END,
           CASE WHEN source_key = h.dispatch_key THEN h.dispatch_digest::text END, $1
      FROM draft JOIN heads h USING (slot) CROSS JOIN clock ORDER BY slot, seq
    ON CONFLICT (product_id, session_id, agent_id, source_key) WHERE source_key IS NOT NULL AND NOT imported DO NOTHING
    RETURNING session_id, agent_id, seq
), retire_steps AS (
    DELETE FROM view_run_step r USING heads h
    WHERE h.retire AND r.product_id=h.owner_id AND r.session_id=h.sid AND r.agent_id=h.aid AND r.seq<h.first_seq
), recovery AS (
    INSERT INTO view_run_step (product_id, session_id, agent_id, seq, run_id, type, step,
                               source_key, format_version, content, content_digest, occurred_at,
                               approval_config, approval_config_digest)
    SELECT $1, h.sid, h.aid, d.seq, h.rid, d.kind, d.step, d.source_key, $2, d.content, d.digest, clock.now,
           d.approval_config, d.approval_config_digest
    FROM draft d JOIN heads h USING (slot)
    JOIN recorded j ON j.session_id=h.sid AND j.agent_id=h.aid AND j.seq=d.seq
    CROSS JOIN clock WHERE d.retained
    RETURNING session_id
), session_head AS (
    -- SV-10: the child is already locked. Moving the main row's session
    -- head also advances its directory revision once per transaction.
    UPDATE view_agent SET journal_head = h.last_seq,
        rev = CASE WHEN h.parent_to_raise IS NOT NULL THEN rev + 1 ELSE rev END
    FROM heads h WHERE NOT h.is_main AND product_id = h.owner_id AND session_id = h.sid
      AND parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = h.previous_head
      AND (h.parent_to_raise IS NULL OR agent_id = h.parent_to_raise)
    RETURNING h.slot, CASE WHEN h.parent_to_raise IS NOT NULL THEN rev END AS parent_rev
), revised AS (
    UPDATE view_agent SET step = h.next_step, open_model_seq = h.model_seq, open_model_outcome = h.model_outcome,
      open_tools = h.tools, last_step_end_seq = h.last_end, folded_through = h.last_seq, rev = h.revision,
      subagent_change_rev = COALESCE((SELECT m.parent_rev FROM session_head m WHERE m.slot = h.slot), subagent_change_rev),
      subagent_result = CASE WHEN h.set_answer THEN h.answer_body ELSE subagent_result END,
      answer_seq = CASE WHEN h.set_answer THEN h.answer_locator ELSE answer_seq END,
      agent_rev = CASE WHEN h.changed THEN h.revision ELSE agent_rev END,
      processes_rev = CASE WHEN h.processes THEN h.revision ELSE processes_rev END,
      status = CASE WHEN h.outcome::text IS NULL THEN status ELSE 'idle' END,
      last_outcome = COALESCE(h.outcome, last_outcome), last_reason = COALESCE(h.reason::text, last_reason),
      finished_at = CASE WHEN h.outcome IS NULL THEN finished_at ELSE clock.now END,
      first_round_finished_at = CASE WHEN h.outcome IS NOT NULL AND first_round_started_at IS NOT NULL
          THEN COALESCE(first_round_finished_at, clock.now) ELSE first_round_finished_at END,
      dispatch_run = CASE WHEN h.outcome IS NOT NULL AND dispatch_run ->> 'run_id' = h.rid::text
          AND dispatch_run ->> 'finished_at' IS NULL
          THEN dispatch_run || jsonb_build_object('outcome', h.outcome::text, 'finished_at', clock.now)
          ELSE dispatch_run END,
      last_completed = CASE WHEN h.outcome = 'completed' THEN clock.now ELSE last_completed END,
      last_model_transport = CASE WHEN h.set_transport THEN h.transport ELSE last_model_transport END,
      model_metrics = COALESCE(h.metrics, model_metrics), context_used = h.meter, context_archive_seq = COALESCE(h.archive_seq::bigint, context_archive_seq),
      blocks = CASE WHEN h.set_blocks THEN h.pending_blocks ELSE blocks END,
      block_deadline = CASE WHEN h.set_blocks THEN h.deadline ELSE block_deadline END,
      block_inbox_wait = CASE WHEN h.set_blocks THEN h.inbox_wait ELSE block_inbox_wait END,
      reactive_overflow_step = COALESCE(h.overflow::bigint, reactive_overflow_step),
      tool_sources = COALESCE(h.catalogue, tool_sources), environment_notice_step = h.notice,
      -- The session head lives on the main row. A main-agent batch already
      -- updates that row here, so the assignment is in this SET. A subagent
      -- batch updates a different row; `session_head` below moves the main
      -- row, and `h.is_main` makes the two updates mutually exclusive so one
      -- statement never writes the same row twice.
      journal_head = CASE WHEN h.is_main::boolean THEN h.last_seq ELSE journal_head END
    FROM heads h CROSS JOIN clock WHERE session_id = h.sid AND agent_id = h.aid AND product_id = h.owner_id
      AND (NOT h.set_answer OR run_id = h.rid)
      AND (h.overflow::bigint IS NULL OR (run_purpose = 'normal'
           AND reactive_overflow_step IS NULL AND reactive_compaction_outcome IS NULL))
      AND (h.parent_to_raise IS NULL OR parent_agent_id = h.parent_to_raise)
      AND (NOT h.is_main::boolean OR (parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = h.previous_head))
    RETURNING h.slot");
    if cards.is_some() {
        sql.push_str(", view_agent.*");
    }
    sql.push_str("
), tool_puts AS (
    INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
    SELECT $1, t.sid, t.aid, t.key, t.value, t.updated_run, t.updated_step
    FROM unnest($50::text[], $51::text[], $52::text[], $53::text[], $54::text[], $55::bigint[])
        AS t(sid, aid, key, value, updated_run, updated_step)
    ON CONFLICT (product_id, session_id, agent_id, key) DO UPDATE SET
        value = excluded.value, updated_run = excluded.updated_run, updated_step = excluded.updated_step
), context_written AS (
    INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message)
    SELECT $1, h.sid, h.aid, x.seq, x.idx, x.entry_key, x.seq,
           replace(x.message, '[' || chr(9) || ']', (to_jsonb(clock.now))::text)
    FROM unnest($45::bigint[], $46::bigint[], $47::bigint[], $48::text[], $49::text[])
         AS x(slot, seq, idx, entry_key, message)
    JOIN heads h USING (slot) JOIN revised USING (slot) CROSS JOIN clock
    WHERE h.is_main OR EXISTS (SELECT 1 FROM session_head m WHERE m.slot=h.slot)
    RETURNING session_id
)");
    if let Some(change) = cards {
        sql.push_str(", patch AS (
            SELECT * FROM json_to_recordset($61::json) AS p(
                seq bigint, idx bigint, entry_key text, last_seq bigint, rev bigint, run_id text,
                step bigint, kind text, request_id text, payload text, previous_last_seq bigint)
        ), written_cards AS (");
        sql.push_str(change);
        sql.push(')');
    }
    sql.push_str("
SELECT h.slot, (SELECT count(*) FROM recorded j WHERE j.session_id=h.sid),
       (SELECT count(*) FROM recovery r WHERE r.session_id=h.sid),
       (SELECT count(*) FROM revised a WHERE a.slot=h.slot), clock.now,
       CASE WHEN h.outcome IS NOT NULL THEN NOT EXISTS (
           SELECT 1 FROM view_agent
           WHERE product_id = $1 AND session_id = h.sid AND agent_id != h.aid AND status = 'running'
       ) ELSE FALSE END,
       (SELECT count(*) FROM session_head m WHERE m.slot=h.slot),
       (SELECT count(*) FROM context_written c WHERE c.session_id=h.sid),
       (SELECT m.parent_rev FROM session_head m WHERE m.slot=h.slot)");
    if cards.is_some() {
        sql.push_str(", (SELECT count(*) FROM written_cards) AS card_count, ");
        sql.push_str(&super::observe::direct_agent_fields(config));
    }
    sql.push_str("\nFROM heads h CROSS JOIN clock");
    if cards.is_some() {
        sql.push_str(" LEFT JOIN revised a ON a.slot=h.slot");
    }
    sql.push_str(" ORDER BY h.slot");
    sql
}
