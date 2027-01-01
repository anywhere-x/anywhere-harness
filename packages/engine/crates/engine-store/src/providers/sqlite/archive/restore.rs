use rusqlite::{Transaction, params};

use crate::store::{
    StoreError,
    archive::{
        ArchiveFact, ArchivePayload,
        restore::{ArchiveProjection, ProcessDirectoryFact, process_directory_facts},
    },
};

use super::super::{
    observe::{TimelineFact, project_timeline_fact},
    run::Target,
};

pub(super) fn rebuild(
    tx: &Transaction<'_>,
    target: Target<'_>,
    owner: &str,
    rows: &[ArchiveFact],
    head: i64,
    revision: i64,
    creation_request_id: Option<&str>,
    creation_content_digest: Option<&[u8]>,
    last_input_at: Option<f64>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<(), StoreError> {
    let factory = masks.factory();
    let plan = ArchiveProjection::fold_with_masks(owner, rows, factory.as_ref())?;
    let state = plan.agent;
    let dispatch_run = state.encode_dispatch_run();
    let config = state.config.as_ref().map(crate::store::journal::canonical_object);
    // Re-created documents and the timeline reset share this restore revision.
    // An observer can detect the rebuild even if it never saw the cold session.
    tx.prepare_cached(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state, status,
             metadata, folded_through, rev, timeline_reset_rev, agent_rev, inbox_rev, run_id, step,
             last_step_end_seq, last_title, started_at, finished_at, last_outcome, last_reason,
             last_completed, config, config_seq, config_request_id, config_occurred_at, source_principal,
             parent_call_id, definition_name, task_title, processes_rev, tool_sources, creation_request_id,
             inherited_subagents, config_sources, subagent_result, last_input_at, rewind_seq, creation_content_digest,
             dispatch_run, first_round_started_at, first_round_finished_at, answer_seq, agent_name, model_metrics, compaction_archives)
         VALUES (?1, ?2, ?3, ?4, 'created', 'idle', ?5, ?6, ?7, ?7, ?7, ?7, ?8, ?9, ?10, ?11,
                 ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?7, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34, ?35, ?36, ?37, ?38, ?39)",
    )?.execute(params![target.session_id, target.agent_id, owner, state.parent_agent_id, state.metadata,
        head, revision, state.run_id, state.step, state.last_step_end, state.title, state.started,
        state.finished, state.outcome, state.reason, state.completed, config, state.config_seq,
        state.config_request_id, state.config_at, state.source, state.parent_call_id,
        state.definition_name, state.task_title, state.tool_sources.encode()?, creation_request_id,
        state.encode_inherited_subagents()?, state.encode_config_sources(), state.subagent_result, last_input_at,
        state.rewind_seq, creation_content_digest, dispatch_run,
        state.first_round_started_at, state.first_round_finished_at, state.answer_seq, state.agent_name, state.model_metrics,
        state.compaction_archives.encode()?])?;
    super::super::tool_state::install(tx, owner, target.session_id, target.agent_id, &plan.tool_state, false)?;

    let mut insert_context = tx.prepare_cached(
        "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, state, message, product_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
    )?;
    for entry in plan.context {
        insert_context.execute(params![
            target.session_id,
            target.agent_id,
            entry.seq,
            entry.idx,
            entry.key,
            entry.last_seq,
            entry.state(),
            entry.message.as_deref(),
            owner,
        ])?;
    }
    // A restore rewrites this session's history: nothing cached for it from
    // before is trusted.
    masks.forget_session(target.session_id);
    for (fact, mask) in plan.visible_facts.iter().zip(&plan.fact_masks) {
        if let Some(result) = crate::store::observe::input_result::rebuild(fact)? {
            super::super::input_result::record(tx, owner, target.session_id, target.agent_id, fact.seq, result)?;
        }
        // CF-30: each fact is projected with the mask of the step it belonged
        // to, frozen by the fold as it replayed the configuration.
        project_timeline_fact(
            tx,
            owner,
            TimelineFact {
                session_id: target.session_id,
                agent_id: target.agent_id,
                seq: unsigned(fact.seq)?,
                rev: unsigned(revision)?,
                run_id: fact.run_id.as_deref(),
                step: fact.step.map(unsigned).transpose()?,
                kind: &fact.kind,
                content: &fact.timeline_content(&plan.legacy_run_usage)?,
                occurred_at: fact.occurred_at,
            },
            mask.as_ref(),
        )?;
    }
    Ok(())
}

fn unsigned(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::InconsistentState)
}

pub(super) fn rebuild_process_directory(
    tx: &Transaction<'_>,
    target: Target<'_>,
    owner: &str,
    payload: &ArchivePayload,
    revision: i64,
) -> Result<(), StoreError> {
    let mut starts = tx.prepare_cached(
        "INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id, device_id,
            call_id, stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, log_path, start_seq,
            registered_at, registered, started_at, rev)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, 0, ?16, ?17)",
    )?;
    let mut settlements = tx.prepare_cached(
        "UPDATE view_process_directory SET outcome = ?7, started_at = coalesce(?8, started_at),
            finished_at = ?9, duration_ms = ?10
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND process_id = ?4
           AND device_id = ?5 AND call_id = ?6",
    )?;
    for fact in process_directory_facts(payload, owner, target.session_id)? {
        match fact {
            ProcessDirectoryFact::Start(start) => {
                let identity = &start.identity;
                starts.execute(params![
                    owner, target.session_id, target.agent_id, identity.key.process_id,
                    identity.device_id, identity.call_id, identity.stable_device_id,
                    identity.runtime_instance_id, start.workspace_id, start.note, start.command, start.cwd,
                    start.log_path, start.seq, start.occurred_at, start.started_at, revision,
                ])?;
            }
            ProcessDirectoryFact::Settlement(notice) => {
                settlements.execute(params![
                    owner, target.session_id, target.agent_id, notice.process_id, notice.device_id,
                    notice.call_id, notice.outcome.as_str(), notice.started_at, notice.finished_at,
                    notice.duration_ms,
                ])?;
            }
        }
    }
    Ok(())
}
