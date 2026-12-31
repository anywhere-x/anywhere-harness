use sqlx_core::{query::query, row::Row};
use sqlx_postgres::{PgConnection, PgRow};

use crate::store::{
    ReplayReceipt, StoreError,
    commit::{PreparedRunCommit, queue::Member},
    delivery::{ChildDispatchConfig, ChildDispatchSource, ChildResultSource, PreparedToolDelivery},
    step_mask::MaskState,
};

use super::super::{
    database::comparison_now,
    run::{AgentState, ConfigRead, Target, agent_state, unsigned},
};
use super::replay;

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests;

pub(super) enum Guarded {
    Replay(ReplayReceipt),
    Fresh(FreshHead),
}

pub(super) struct FreshHead {
    /// N-04: a fact clock for projecting tool cards before the journal write.
    /// Never the lease comparison clock, which may include a test offset.
    pub(super) projection_at: Option<f64>,
    /// HK-14. Writers of this Run's hook notices take the same session
    /// fence. A negative observation remains valid until this commit ends.
    pub(super) has_hook_notices: bool,
    pub(super) state: AgentState,
    pub(super) unused_call: Option<String>,
    pub(super) tool_sources: Option<String>,
    child_dispatch: Option<LockedChildDispatch>,
    pub(super) result_source: Option<ChildResultSource>,
    /// Configuration read only for the context meter when the guard did not
    /// carry it. It never changes projection's configuration input.
    pub(super) usage_config: Option<String>,
}

struct LockedChildDispatch {
    principal: Option<String>,
}

impl FreshHead {
    pub(super) fn child_dispatch_source<'a>(&'a self, target: Target<'a>) -> Option<ChildDispatchSource<'a>> {
        self.child_dispatch.as_ref().map(|dispatch| ChildDispatchSource {
            product_id: &self.state.product_id,
            session_id: target.session_id,
            agent_id: target.agent_id,
            parent_agent_id: self.state.parent_agent_id.as_deref(),
            principal: dispatch.principal.as_deref(),
            config: ChildDispatchConfig::Full(self.state.config.as_deref()),
        })
    }
}

/// The caller takes the session advisory lock in a previous statement, so this
/// statement sees the prior holder's committed replay identity.
pub(super) async fn read_commit_guard(
    connection: &mut PgConnection,
    target: Target<'_>,
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
    masks: &MaskState,
) -> Result<Guarded, StoreError> {
    let input = guard_input(target, request, masks, delivery)?;
    let mut rows = read_guard_rows(connection, &[input]).await?;
    decode_guard(
        &rows.pop().ok_or(StoreError::InconsistentState)?,
        request,
        delivery,
    )
}

/// The caller already holds every session fence. A replay includes its typed delivery.
pub(super) async fn read_group_guards(
    connection: &mut PgConnection,
    members: &[Member],
    masks: &MaskState,
) -> Result<Vec<Guarded>, StoreError> {
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let inputs = members
        .iter()
        .map(|member| {
            let request = &member.request;
            guard_input(
                Target {
                    session_id: &request.session_id,
                    agent_id: &request.agent_id,
                },
                request,
                masks,
                member.delivery.as_deref(),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let rows = read_guard_rows(connection, &inputs).await?;
    rows.iter()
        .zip(members)
        .map(|(row, member)| decode_guard(row, &member.request, member.delivery.as_deref()))
        .collect()
}

struct GuardInput<'a> {
    session_id: &'a str,
    agent_id: &'a str,
    token: &'a str,
    mode: i32,
    product_id: &'a str,
    source_key: &'a str,
    read_mask_config: bool,
    resolves_tools: bool,
    proposed_call: Option<&'a str>,
    child_dispatch: bool,
    ends_run: bool,
    prior_answer: bool,
}

fn guard_input<'a>(
    target: Target<'a>,
    request: &'a PreparedRunCommit,
    masks: &MaskState,
    delivery: Option<&PreparedToolDelivery>,
) -> Result<GuardInput<'a>, StoreError> {
    let source_key = &request
        .rows
        .last()
        .ok_or(StoreError::RequestConflict)?
        .source_key;
    let mode = if request.checks_manual_compaction() {
        ConfigRead::CheckManualCompaction
    } else {
        ConfigRead::Never
    };
    // CF-30: a wired deployment reads the configuration in this same statement
    // (no extra statement) only when this batch contains a model-output fact.
    // Catalogue resolution independently needs the configuration when its
    // MCP source is present. Neither projection requests last_model_transport.
    let read_mask_config = masks.is_wired()
        && request
            .rows
            .iter()
            .any(|row| crate::store::step_mask::is_model_output_fact(row.kind.name()));
    let mode = match mode {
        ConfigRead::Never => 0_i32,
        ConfigRead::PendingInput => 1,
        ConfigRead::Always => 2,
        ConfigRead::CheckManualCompaction => 3,
    };
    Ok(GuardInput {
        session_id: target.session_id,
        agent_id: target.agent_id,
        token: &request.lease.0,
        mode,
        product_id: &request.product_id,
        source_key,
        read_mask_config,
        proposed_call: request.proposed_call(),
        resolves_tools: request.resolves_tools(),
        child_dispatch: delivery.is_some_and(PreparedToolDelivery::needs_child_dispatch_source),
        ends_run: request.tail().ends_run(),
        prior_answer: request.needs_prior_answer(),
    })
}

// The per-member materialized clock consumes the locked lease row before
// sampling time. A missing lease still yields one row for archive and replay.
const READ_GUARDS: &str = concat!(
        "SELECT requested.ordinal, guarded.*
         FROM unnest(
             $1::text[], $2::text[], $3::text[], $4::int[], $5::text[], $6::text[], $7::boolean[], $8::text[], $9::boolean[], $10::boolean[],
             $11::boolean[], $12::boolean[]
         ) WITH ORDINALITY AS requested(
             session_id, agent_id, token, config_mode, product_id, source_key, read_mask_config, proposed_call, resolves_tools, child_dispatch,
             ends_run, prior_answer, ordinal
         )
         CROSS JOIN LATERAL (
         WITH held AS MATERIALIZED (
             SELECT product_id, expires_at FROM lease
             WHERE lease.session_id = requested.session_id AND lease.agent_id = requested.agent_id
                 AND lease.token = requested.token
             FOR NO KEY UPDATE
         ), clock AS MATERIALIZED (
             SELECT ", comparison_now!(), " AS now
             FROM (SELECT 1) AS tick
             LEFT JOIN held ON true
             LIMIT 1
         ), archive AS MATERIALIZED (
             SELECT EXISTS (SELECT 1 FROM archive_block
                            WHERE archive_block.product_id = requested.product_id
                              AND archive_block.session_id = requested.session_id) AS archived
         ), identity AS MATERIALIZED (
             SELECT i.run_id, i.seq, i.first_seq, i.revision, i.preceding_seq, i.batch_digest
             FROM archive AS a
             LEFT JOIN run_source_identity AS i ON NOT a.archived
               AND i.product_id = requested.product_id AND i.session_id = requested.session_id AND i.agent_id = requested.agent_id AND i.source_key = requested.source_key
               AND EXISTS (SELECT 1 FROM view_agent AS v
                           WHERE v.product_id = requested.product_id AND v.session_id = requested.session_id AND v.agent_id = requested.agent_id)
         ), agent AS MATERIALIZED (
             SELECT a.product_id, a.status, a.run_id, a.step, a.rev, a.folded_through, a.config_seq, a.context_used, a.model_metrics,
                    (a.config_sources ->> 'mcps')::bigint AS mcp_config_source,
                    a.open_model_seq, a.open_model_outcome, a.open_tools, a.last_step_end_seq,
                    a.environment_notice_step,
                    a.parent_agent_id, a.last_outcome, a.blocks IS NOT NULL AS has_pending_blocks,
                    CASE WHEN requested.config_mode = 2 AND a.status = 'running' THEN a.last_model_transport END AS last_model_transport,
                    CASE WHEN requested.resolves_tools THEN a.tool_sources END AS tool_sources,
                    CASE WHEN requested.child_dispatch OR requested.read_mask_config
                        OR (requested.resolves_tools AND a.config_sources ->> 'mcps' IS NOT NULL)
                        OR requested.config_mode = 2 OR (requested.config_mode = 1 AND EXISTS (
                        SELECT 1 FROM inbox WHERE inbox.session_id = requested.session_id AND inbox.agent_id = requested.agent_id
                          AND product_id = a.product_id AND kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
                    )) THEN a.config END AS config,
                    CASE WHEN requested.child_dispatch THEN a.source_principal END AS dispatch_principal,
                    CASE WHEN requested.ends_run THEN EXISTS (
                        SELECT 1 FROM inbox i WHERE i.product_id = a.product_id
                        AND i.session_id = a.session_id AND i.agent_id = a.agent_id AND i.hook_run_id = a.run_id
                    ) ELSE false END AS has_hook_notices,
                    CASE WHEN requested.ends_run AND a.parent_agent_id IS NOT NULL THEN a.last_title END AS last_title,
                    CASE WHEN requested.ends_run AND a.parent_agent_id IS NOT NULL THEN a.source_principal END AS source_principal,
                    CASE WHEN requested.prior_answer AND a.parent_agent_id IS NOT NULL THEN a.subagent_result END AS prior_answer,
                    CASE WHEN requested.prior_answer AND a.parent_agent_id IS NOT NULL THEN a.answer_seq END AS prior_answer_seq,
                    CASE WHEN requested.config_mode = 3 THEN a.compaction_intent_seq IS NOT NULL OR EXISTS (
                        SELECT 1 FROM inbox WHERE inbox.session_id = requested.session_id AND inbox.agent_id = requested.agent_id
                          AND product_id = a.product_id AND kind = 'user_message' AND compaction_intent
                    ) ELSE false END AS pending_manual_compaction,
                    CASE WHEN a.parent_agent_id IS NULL THEN a.journal_head
                         ELSE COALESCE((
                             SELECT main.journal_head FROM view_agent AS main
                             WHERE main.product_id = a.product_id AND main.session_id = a.session_id
                               AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
                         ), a.journal_head)
                    END AS journal_head
             FROM view_agent AS a
             CROSS JOIN clock
             WHERE a.session_id = requested.session_id AND a.agent_id = requested.agent_id AND a.creation_state = 'created'
                 AND a.product_id = (SELECT product_id FROM held)
                 AND (SELECT expires_at FROM held) > clock.now
                 AND NOT (SELECT archived FROM archive)
                 AND (SELECT seq FROM identity) IS NULL
             FOR NO KEY UPDATE OF a
         )
         SELECT archive.archived,
                CASE WHEN requested.proposed_call IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM tool_result_identity AS t WHERE t.product_id = requested.product_id
                      AND t.session_id = requested.session_id AND t.agent_id = requested.agent_id
                      AND t.call_id = requested.proposed_call
                ) THEN requested.proposed_call END AS unused_call,
                identity.run_id AS replay_run_id, identity.seq AS replay_seq,
                identity.first_seq AS replay_first_seq, identity.revision AS replay_revision,
                identity.preceding_seq AS replay_preceding, identity.batch_digest AS replay_digest,
                (SELECT expires_at FROM held) > clock.now AS valid,
                (SELECT expires_at FROM held) - clock.now AS lease_remaining,
                agent.product_id, agent.status, agent.run_id, agent.step, agent.rev, agent.folded_through,
                agent.config_seq, agent.context_used, agent.model_metrics, agent.mcp_config_source,
                agent.open_model_seq, agent.open_model_outcome, agent.open_tools, agent.last_step_end_seq,
                agent.environment_notice_step, agent.parent_agent_id, agent.last_outcome,
                agent.has_pending_blocks, agent.last_model_transport, agent.config, agent.tool_sources,
                agent.pending_manual_compaction, agent.journal_head, agent.dispatch_principal,
                agent.has_hook_notices, agent.last_title, agent.source_principal, agent.prior_answer, agent.prior_answer_seq,
                CASE WHEN agent.product_id IS NOT NULL AND agent.parent_agent_id IS NULL
                     THEN EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision END AS projection_at
         FROM clock
         CROSS JOIN archive
         LEFT JOIN identity ON true
         LEFT JOIN agent ON true
         ) AS guarded
         ORDER BY requested.ordinal",
    );

async fn read_guard_rows(
    connection: &mut PgConnection,
    inputs: &[GuardInput<'_>],
) -> Result<Vec<PgRow>, StoreError> {
    let rows = query(READ_GUARDS)
        .bind(
            inputs
                .iter()
                .map(|input| input.session_id)
                .collect::<Vec<_>>(),
        )
        .bind(
            inputs
                .iter()
                .map(|input| input.agent_id)
                .collect::<Vec<_>>(),
        )
        .bind(inputs.iter().map(|input| input.token).collect::<Vec<_>>())
        .bind(inputs.iter().map(|input| input.mode).collect::<Vec<_>>())
        .bind(
            inputs
                .iter()
                .map(|input| input.product_id)
                .collect::<Vec<_>>(),
        )
        .bind(
            inputs
                .iter()
                .map(|input| input.source_key)
                .collect::<Vec<_>>(),
        )
        .bind(
            inputs
                .iter()
                .map(|input| input.read_mask_config)
                .collect::<Vec<_>>(),
        )
        .bind(
            inputs
                .iter()
                .map(|input| input.proposed_call)
                .collect::<Vec<_>>(),
        )
        .bind(inputs.iter().map(|input| input.resolves_tools).collect::<Vec<_>>())
        .bind(inputs.iter().map(|input| input.child_dispatch).collect::<Vec<_>>())
        .bind(inputs.iter().map(|input| input.ends_run).collect::<Vec<_>>())
        .bind(inputs.iter().map(|input| input.prior_answer).collect::<Vec<_>>())
        .fetch_all(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
    if rows.len() != inputs.len() {
        return Err(StoreError::InconsistentState);
    }
    for (index, row) in rows.iter().enumerate() {
        let ordinal: i64 = row.try_get("ordinal").map_err(StoreError::backend)?;
        if usize::try_from(ordinal).ok() != Some(index + 1) {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(rows)
}

fn decode_guard(
    row: &PgRow,
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
) -> Result<Guarded, StoreError> {
    let replay = replay::replay_decision(
        request,
        delivery,
        row.try_get("archived").map_err(StoreError::backend)?,
        row.try_get("replay_run_id").map_err(StoreError::backend)?,
        row.try_get("replay_seq").map_err(StoreError::backend)?,
        row.try_get("replay_first_seq")
            .map_err(StoreError::backend)?,
        row.try_get("replay_revision")
            .map_err(StoreError::backend)?,
        row.try_get("replay_preceding")
            .map_err(StoreError::backend)?,
        row.try_get("replay_digest").map_err(StoreError::backend)?,
    )?;
    if let Some(receipt) = replay {
        return Ok(Guarded::Replay(receipt));
    }
    let live = row
        .try_get::<Option<bool>, _>("valid")
        .map_err(StoreError::backend)?
        .unwrap_or(false);
    if !live {
        return Err(StoreError::LeaseDenied);
    }
    let mut state = agent_state(row)?;
    state.lease_remaining_seconds = row
        .try_get("lease_remaining")
        .map_err(StoreError::backend)?;
    state.pending_manual_compaction = row
        .try_get("pending_manual_compaction")
        .map_err(StoreError::backend)?;
    state.mcp_config_source = row
        .try_get::<Option<i64>, _>("mcp_config_source")
        .map_err(StoreError::backend)?
        .map(|value| {
            std::num::NonZeroU64::new(unsigned(value)?)
                .filter(|seq| seq.get() <= state.config_seq)
                .ok_or(StoreError::InconsistentState)
        })
        .transpose()?;
    Ok(Guarded::Fresh(FreshHead {
        projection_at: row.try_get("projection_at").map_err(StoreError::backend)?,
        has_hook_notices: row.try_get("has_hook_notices").map_err(StoreError::backend)?,
        result_source: (request.tail().ends_run() && state.parent_agent_id.is_some())
            .then(|| decode_result_source(row)).transpose()?,
        state,
        tool_sources: row.try_get("tool_sources").map_err(StoreError::backend)?,
        unused_call: row.try_get("unused_call").map_err(StoreError::backend)?,
        child_dispatch: if delivery.is_some_and(PreparedToolDelivery::needs_child_dispatch_source) {
            Some(LockedChildDispatch {
                principal: row.try_get("dispatch_principal").map_err(StoreError::backend)?,
            })
        } else {
            None
        },
        usage_config: None,
    }))
}

/// Stop and blocking settlement already hold the target lock but do not
/// enter READ_GUARDS. Read the same fields before updating that locked row.
pub(super) async fn read_result_source(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    prior_answer: bool,
) -> Result<ChildResultSource, StoreError> {
    let row = query(
        "SELECT last_title, source_principal,
                CASE WHEN $5 THEN subagent_result END AS prior_answer,
                CASE WHEN $5 THEN answer_seq END AS prior_answer_seq
         FROM view_agent WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND run_id=$4",
    )
    .bind(product_id).bind(target.session_id).bind(target.agent_id).bind(run_id)
    .bind(prior_answer).fetch_one(connection).await.map_err(StoreError::backend)?;
    decode_result_source(&row)
}

fn decode_result_source(row: &PgRow) -> Result<ChildResultSource, StoreError> {
    let title: Vec<u8> = row.try_get("last_title").map_err(StoreError::backend)?;
    let body: Option<Vec<u8>> = row.try_get("prior_answer").map_err(StoreError::backend)?;
    Ok(ChildResultSource {
        title: String::from_utf8(title).map_err(|_| StoreError::InconsistentState)?,
        principal: row.try_get("source_principal").map_err(StoreError::backend)?,
        prior: (
            body.map(String::from_utf8).transpose().map_err(|_| StoreError::InconsistentState)?,
            row.try_get("prior_answer_seq").map_err(StoreError::backend)?,
        ),
    })
}
