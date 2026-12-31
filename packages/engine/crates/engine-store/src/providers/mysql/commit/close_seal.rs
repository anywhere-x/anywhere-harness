use std::{collections::HashSet, fmt::Write};

use serde::Serialize;
use sqlx_core::query::query;
use sqlx_mysql::MySqlConnection;

use crate::store::{RunRowKind, StoreError, blocking::projection::PendingKind};

use super::super::super::{
    blocking::pending_columns,
    database::{backend, comparison_now},
    run_facts::journal_source_matches,
    run_state::sql_sequence,
};
use super::super::run_source::ReceiptFields;
use super::{CheckpointKind, ClosePlan};

#[derive(Serialize)]
struct AgentProjection<'a> {
    session_id: &'a str,
    agent_id: &'a str,
    run_id: &'a str,
    parent_agent_id: Option<&'a str>,
    parent_revision: Option<i64>,
    previous_seq: i64,
    previous_rev: i64,
    journal_head: i64,
    boundary: u8,
    step: i64,
    last_step_end_seq: Option<i64>,
    model_metrics: Option<&'a str>,
    step_recovery: Option<&'a str>,
    open_model_seq: Option<i64>,
    open_model_outcome: Option<&'static str>,
    open_tools: Option<String>,
    blocks: Option<String>,
    block_deadline: Option<f64>,
    block_inbox_wait: Option<u8>,
    update_model_transport: u8,
    last_model_transport: Option<String>,
    final_seq: i64,
    revision: i64,
    last_outcome: Option<&'a str>,
    last_reason: Option<&'a str>,
    finished_at: Option<f64>,
    subagent_result: Option<&'a str>,
    answer_seq: Option<i64>,
    context_used: Option<i64>,
    context_archive_seq: Option<i64>,
    tool_sources: Option<&'a str>,
    environment_notice_step: Option<i64>,
}

#[derive(Serialize)]
struct ReceiptSeal<'a> {
    session_id: &'a str,
    agent_id: &'a str,
    run_id: &'a str,
    token: &'a str,
    source_key: &'a str,
    kind: &'static str,
    final_seq: i64,
    first_seq: i64,
    revision: i64,
    preceding_seq: Option<i64>,
    digest: String,
}

macro_rules! projection_rows {
    ($extra:literal) => {
        concat!("JSON_TABLE(?, '$[*]' COLUMNS (
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session_id' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent_id' ERROR ON ERROR,
            run_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.run_id' ERROR ON ERROR,
            parent_agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.parent_agent_id' ERROR ON ERROR,
            parent_revision BIGINT PATH '$.parent_revision' ERROR ON ERROR,
            previous_seq BIGINT PATH '$.previous_seq' ERROR ON ERROR,
            previous_rev BIGINT PATH '$.previous_rev' ERROR ON ERROR,
            journal_head BIGINT PATH '$.journal_head' ERROR ON ERROR,
            boundary TINYINT PATH '$.boundary' ERROR ON ERROR,
            step BIGINT PATH '$.step' ERROR ON ERROR,
            last_step_end_seq BIGINT PATH '$.last_step_end_seq' ERROR ON ERROR,
            model_metrics LONGTEXT PATH '$.model_metrics' ERROR ON ERROR,
            step_recovery LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.step_recovery' ERROR ON ERROR,
            open_model_seq BIGINT PATH '$.open_model_seq' ERROR ON ERROR,
            open_model_outcome VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.open_model_outcome' ERROR ON ERROR,
            open_tools LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.open_tools' ERROR ON ERROR,
            blocks LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.blocks' ERROR ON ERROR,
            block_deadline DOUBLE PATH '$.block_deadline' ERROR ON ERROR,
            block_inbox_wait TINYINT PATH '$.block_inbox_wait' ERROR ON ERROR,
            update_model_transport TINYINT PATH '$.update_model_transport' ERROR ON ERROR,
            last_model_transport LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.last_model_transport' ERROR ON ERROR,
            final_seq BIGINT PATH '$.final_seq' ERROR ON ERROR,
            revision BIGINT PATH '$.revision' ERROR ON ERROR,
            last_outcome VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.last_outcome' ERROR ON ERROR,
            last_reason LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.last_reason' ERROR ON ERROR,
            finished_at DOUBLE PATH '$.finished_at' ERROR ON ERROR,
            subagent_result LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.subagent_result' ERROR ON ERROR,
            answer_seq BIGINT PATH '$.answer_seq' ERROR ON ERROR,
            context_used BIGINT PATH '$.context_used' ERROR ON ERROR,
            context_archive_seq BIGINT PATH '$.context_archive_seq' ERROR ON ERROR,
            tool_sources LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PATH '$.tool_sources' ERROR ON ERROR,
            environment_notice_step BIGINT PATH '$.environment_notice_step' ERROR ON ERROR", $extra, "
        )) AS wanted")
    };
}

macro_rules! subject_conditions {
    () => {
        " AND a.creation_state = 'created' AND a.status = 'running'
          AND a.run_id = wanted.run_id AND a.config_seq > 0
          AND a.folded_through = wanted.previous_seq AND a.rev = wanted.previous_rev
          AND (wanted.boundary = 0
               OR (a.step = wanted.step AND a.last_step_end_seq <=> wanted.last_step_end_seq))"
    };
}

macro_rules! subject_assignments {
    () => {
        " a.step = wanted.step, a.last_step_end_seq = wanted.last_step_end_seq,
          a.model_metrics = wanted.model_metrics,
          a.step_recovery = wanted.step_recovery,
          a.open_model_seq = IF(wanted.boundary = 0, wanted.open_model_seq, a.open_model_seq),
          a.open_model_outcome = IF(wanted.boundary = 0, wanted.open_model_outcome, a.open_model_outcome),
          a.open_tools = IF(wanted.boundary = 0, wanted.open_tools, a.open_tools),
          a.blocks = IF(wanted.boundary = 0, wanted.blocks, a.blocks),
          a.block_deadline = IF(wanted.boundary = 0, wanted.block_deadline, a.block_deadline),
          a.block_inbox_wait = IF(wanted.boundary = 0, wanted.block_inbox_wait, a.block_inbox_wait),
          a.rev = wanted.revision,
          a.agent_rev = CASE WHEN wanted.revision <> wanted.previous_rev
                             THEN wanted.revision ELSE a.agent_rev END,
          a.last_model_transport = CASE WHEN wanted.update_model_transport = 1
              THEN wanted.last_model_transport ELSE a.last_model_transport END,
          a.context_used = wanted.context_used,
          a.context_archive_seq = COALESCE(wanted.context_archive_seq, a.context_archive_seq),
          a.tool_sources = COALESCE(wanted.tool_sources, a.tool_sources),
          a.environment_notice_step = wanted.environment_notice_step"
    };
}

macro_rules! terminal_assignments {
    () => {
        ", a.status = CASE WHEN wanted.last_outcome IS NOT NULL THEN 'idle' ELSE a.status END,
           a.last_outcome = COALESCE(wanted.last_outcome, a.last_outcome),
           a.last_reason = COALESCE(wanted.last_reason, a.last_reason),
           a.finished_at = COALESCE(wanted.finished_at, a.finished_at),
           a.last_completed = CASE WHEN wanted.last_outcome = 'completed'
                                   THEN wanted.finished_at ELSE a.last_completed END"
    };
}

// Text terminals reach this update with NULL dispatch_run and first_round_started_at.
macro_rules! update_main {
    ($cols:literal, $join:expr, $seal:literal) => {
        concat!("UPDATE ", projection_rows!($cols), "
            STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
              ON a.product_id = ? AND a.session_id = wanted.session_id AND a.agent_id = wanted.agent_id
             AND a.parent_agent_id IS NULL AND a.journal_head = wanted.journal_head AND a.journal_head > 0",
            subject_conditions!(), $join,
            " SET a.folded_through = wanted.final_seq,",
            subject_assignments!(), terminal_assignments!(),
            ", a.journal_head = wanted.final_seq", $seal)
    };
}

const UPDATE_MAIN_AGENTS: &str = update_main!("", "", "");

// A homogeneous main-agent batch has one final write. Check every lease and
// source identity in that statement, after context and tool cards are durable
// within the transaction. A missing pair rejects the entire batch.
const SEAL_MAIN: &str = update_main!(
    ", token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.seal.token' ERROR ON ERROR,
      source_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.seal.source_key' ERROR ON ERROR,
      kind LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.seal.kind' ERROR ON ERROR,
      first_seq BIGINT PATH '$.seal.first_seq' ERROR ON ERROR,
      preceding_seq BIGINT PATH '$.seal.preceding_seq' ERROR ON ERROR,
      digest CHAR(64) CHARACTER SET ascii PATH '$.seal.digest' ERROR ON ERROR",
    concat!("
        STRAIGHT_JOIN run_source_identity AS j FORCE INDEX (run_source_identity_key)
          ON j.product_id = a.product_id AND j.session_id = wanted.session_id AND j.agent_id = wanted.agent_id
         AND j.run_id = wanted.run_id AND j.seq = wanted.final_seq AND j.kind = wanted.kind
         AND j.batch_digest IS NULL AND ", journal_source_matches!(j, "wanted.source_key"), "
        STRAIGHT_JOIN lease AS l FORCE INDEX (PRIMARY)
          ON l.product_id = j.product_id AND l.session_id = j.session_id AND l.agent_id = j.agent_id
         AND l.token = wanted.token AND l.expires_at > ", comparison_now!()),
    ", j.first_seq = wanted.first_seq, j.revision = wanted.revision,
       j.preceding_seq = wanted.preceding_seq, j.batch_digest = UNHEX(wanted.digest)"
);

const UPDATE_SUBAGENTS: &str = concat!(
    "UPDATE ",
    projection_rows!(""),
    "
    STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
      ON a.product_id = ? AND a.session_id = wanted.session_id AND a.agent_id = wanted.agent_id
     AND a.parent_agent_id = wanted.parent_agent_id",
    subject_conditions!(),
    "
    STRAIGHT_JOIN view_agent AS m FORCE INDEX (PRIMARY)
      ON m.product_id = a.product_id AND m.session_id = a.session_id AND m.agent_id = a.parent_agent_id
     AND m.parent_agent_id IS NULL AND m.creation_state = 'created'
     AND m.journal_head = wanted.journal_head AND m.journal_head > 0
     AND m.rev = wanted.parent_revision - 1
    SET a.folded_through = wanted.final_seq,",
    subject_assignments!(),
    terminal_assignments!(),
    ", a.dispatch_run = CASE WHEN wanted.last_outcome IS NOT NULL
           AND JSON_TYPE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) = 'STRING'
           AND CAST(JSON_UNQUOTE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) AS BINARY) = CAST(wanted.run_id AS BINARY)
           AND JSON_TYPE(JSON_EXTRACT(a.dispatch_run, '$.outcome')) = 'NULL'
           THEN JSON_SET(a.dispatch_run, '$.outcome', CAST(wanted.last_outcome AS CHAR CHARACTER SET utf8mb4),
                         '$.finished_at', CAST(wanted.finished_at AS DOUBLE))
           ELSE a.dispatch_run END,
       a.first_round_finished_at = CASE WHEN a.first_round_started_at IS NOT NULL
           THEN COALESCE(a.first_round_finished_at, wanted.finished_at) ELSE a.first_round_finished_at END,
       a.subagent_result = CASE WHEN wanted.last_outcome IS NOT NULL
           THEN wanted.subagent_result ELSE a.subagent_result END,
       a.answer_seq = CASE WHEN wanted.last_outcome IS NOT NULL
           THEN wanted.answer_seq ELSE a.answer_seq END",
    ", a.subagent_change_rev = wanted.parent_revision,
       m.rev = wanted.parent_revision, m.journal_head = wanted.final_seq",
);

// L-04. Seal under the session fences. Terminal checkpoints also recheck
// the database clock when releasing the leases after the receipts.
const SEAL_RECEIPTS: &str = concat!(
    "UPDATE JSON_TABLE(?, '$[*]' COLUMNS (
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session_id' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent_id' ERROR ON ERROR,
        run_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.run_id' ERROR ON ERROR,
        token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.token' ERROR ON ERROR,
        source_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.source_key' ERROR ON ERROR,
        kind LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.kind' ERROR ON ERROR,
        final_seq BIGINT PATH '$.final_seq' ERROR ON ERROR,
        first_seq BIGINT PATH '$.first_seq' ERROR ON ERROR,
        revision BIGINT PATH '$.revision' ERROR ON ERROR,
        preceding_seq BIGINT PATH '$.preceding_seq' ERROR ON ERROR,
        digest CHAR(64) CHARACTER SET ascii PATH '$.digest' ERROR ON ERROR
    )) AS wanted
    STRAIGHT_JOIN run_source_identity AS j FORCE INDEX (run_source_identity_key)
      ON j.product_id = ? AND j.session_id = wanted.session_id AND j.agent_id = wanted.agent_id
     AND j.run_id = wanted.run_id AND j.seq = wanted.final_seq AND j.kind = wanted.kind
     AND j.batch_digest IS NULL AND ",
    journal_source_matches!(j, "wanted.source_key"),
    "
    STRAIGHT_JOIN lease AS l FORCE INDEX (PRIMARY)
      ON l.product_id = j.product_id AND l.session_id = j.session_id AND l.agent_id = j.agent_id
     AND l.token = wanted.token AND l.expires_at > ",
    comparison_now!(),
    "
    SET j.first_seq = wanted.first_seq, j.revision = wanted.revision,
        j.preceding_seq = wanted.preceding_seq, j.batch_digest = UNHEX(wanted.digest)",
);

const RELEASE_LEASES: &str = concat!(
    "DELETE l FROM JSON_TABLE(?, '$[*]' COLUMNS (
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session_id' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent_id' ERROR ON ERROR,
        token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.token' ERROR ON ERROR
    )) AS wanted
    STRAIGHT_JOIN lease AS l FORCE INDEX (PRIMARY)
      ON l.product_id = ? AND l.session_id = wanted.session_id AND l.agent_id = wanted.agent_id
     AND l.token = wanted.token AND l.expires_at > ",
    comparison_now!(),
);

/// Project already-appended checkpoints, then seal their replay anchors. The caller
/// holds the session fences and rolls back the transaction on any error.
pub(super) async fn project_and_seal(
    conn: &mut MySqlConnection,
    closes: &[ClosePlan<'_>],
) -> Result<(), StoreError> {
    if !(2..=super::MAX_CLOSES).contains(&closes.len()) {
        return Err(StoreError::InconsistentState);
    }
    let product_id = closes[0].checkpoint.product_id;
    let group_kind = closes[0].kind;
    let child_terminal = group_kind == CheckpointKind::ChildTerminal;
    let inbox_park = group_kind == CheckpointKind::InboxPark;
    let releases_lease = group_kind.tail().releases_lease();
    let mut sessions = HashSet::with_capacity(closes.len());
    let mut main_agents = Vec::with_capacity(closes.len());
    let mut subagents = Vec::with_capacity(closes.len());
    let mut receipts = Vec::with_capacity(closes.len());
    for close in closes {
        let checkpoint = &close.checkpoint;
        let target = checkpoint.target;
        let request = close.request;
        let plan = &close.plan;
        let open = plan.open.as_ref();
        let terminal = plan.terminal.as_ref();
        let child_result = close.child_result.as_ref();
        let child_dispatch = super::writes::child_dispatch_digest(close)?.is_some();
        let kind = close.kind;
        let tail = match (kind, plan.rows.as_slice()) {
            (CheckpointKind::ChildDispatch, [.., end])
                if child_dispatch && plan.delta.observation.is_none() =>
            {
                end
            }
            (CheckpointKind::ToolClose, [tool, end])
                if tool.draft.kind == RunRowKind::ToolEnded
                    && end.draft.kind == RunRowKind::StepEnded
                    && plan.last_step_end == Some(end.seq)
                    && close.tool_sources.is_none() =>
            {
                end
            }
            (CheckpointKind::Boundary, [notice])
                if notice.draft.kind == RunRowKind::BoundaryNotice
                    && close.tool_sources.is_none() =>
            {
                notice
            }
            (CheckpointKind::Boundary, [resolved, notice])
                if resolved.draft.kind == RunRowKind::ToolsResolved
                    && notice.draft.kind == RunRowKind::BoundaryNotice
                    && close.tool_sources.is_some() =>
            {
                notice
            }
            (CheckpointKind::ToolDispatch, [start, model, tool])
                if start.draft.kind == RunRowKind::StepStarted
                    && model.draft.kind == RunRowKind::ModelCall
                    && tool.draft.kind == RunRowKind::ToolDispatched =>
            {
                tool
            }
            (CheckpointKind::InboxPark, [start, model, dispatch, wait])
                if checkpoint.is_main
                    && start.draft.kind == RunRowKind::StepStarted
                    && model.draft.kind == RunRowKind::ModelCall
                    && dispatch.draft.kind == RunRowKind::ToolDispatched
                    && wait.draft.kind == RunRowKind::WaitStarted
                    && wait.draft.content["lease_released"].as_bool() == Some(true) =>
            {
                let open = open.ok_or(StoreError::InconsistentState)?;
                let [tool] = open.tools.as_slice() else {
                    return Err(StoreError::InconsistentState);
                };
                let block = tool.block.as_ref().ok_or(StoreError::InconsistentState)?;
                if open.model_seq != model.seq
                    || open.outcome.as_str() != "completed"
                    || dispatch.call_id != Some(tool.call_id.as_str())
                    || wait.call_id != dispatch.call_id
                    || tool.dispatched != Some(dispatch.seq)
                    || tool.ended.is_some()
                    || block.started != wait.seq
                    || block.ended.is_some()
                    || block.block.kind != PendingKind::InboxWait
                    || !block.block.valid()
                {
                    return Err(StoreError::InconsistentState);
                }
                wait
            }
            (
                CheckpointKind::TextTerminal | CheckpointKind::ChildTerminal,
                [start, _, end, run_end],
            ) if checkpoint.is_main != child_terminal
                && start.draft.kind == RunRowKind::StepStarted
                && request.closes_text_step()
                && plan.last_step_end == Some(end.seq)
                && terminal.is_some_and(|terminal| terminal.outcome == "completed")
                && close.recovery.is_none() =>
            {
                run_end
            }
            _ => return Err(StoreError::InconsistentState),
        };
        let (parent_agent_id, parent_revision) = match close.parent.as_ref() {
            None if checkpoint.is_main => (None, None),
            Some(parent)
                if !checkpoint.is_main
                    && parent.agent_id != target.agent_id
                    && parent.revision > 0
                    && parent.journal_head == close.journal_head
                    && close.previous.revision < plan.version.revision =>
            {
                (Some(parent.agent_id), Some(parent.revision))
            }
            _ => return Err(StoreError::InconsistentState),
        };
        if !kind.compatible_with(group_kind)
            || checkpoint.product_id != product_id
            || !sessions.insert(target.session_id)
            || request.product_id != product_id
            || request.session_id != target.session_id
            || request.agent_id != target.agent_id
            || request.run_id != checkpoint.run_id
            || request.tail() != group_kind.tail()
            || request.expected.journal_seq != close.previous.journal_seq
            || request.expected.revision > close.previous.revision
            || close.previous.journal_seq > close.journal_head
            || close.journal_head.checked_add(1) != Some(plan.first_seq)
            || checkpoint.batch.version != plan.version
            || checkpoint.batch.first_seq != plan.first_seq
            || plan.version.journal_seq != tail.seq
            || plan.rows.len() != request.rows.len()
            || plan.rows.iter().zip(&request.rows).enumerate().any(
                |(offset, (folded, requested))| {
                    plan.first_seq.checked_add(offset as u64) != Some(folded.seq)
                        || folded.draft.kind != requested.kind
                        || folded.draft.source_key != requested.source_key
                        || folded.draft.serialized != requested.serialized
                },
            )
            || open.is_some() != kind.dispatches_tool()
            || terminal.is_some() != kind.terminal()
            || child_result.is_some() != child_terminal
        {
            return Err(StoreError::InconsistentState);
        }

        let previous_seq = sql_sequence(close.previous.journal_seq)?;
        let final_seq = sql_sequence(plan.version.journal_seq)?;
        let revision = sql_sequence(plan.version.revision)?;
        let pending = pending_columns(open.filter(|_| inbox_park))?;
        let (update_model_transport, last_model_transport) =
            plan.transport_update(checkpoint.run_id)?.into_columns();
        let projection = AgentProjection {
            session_id: target.session_id,
            agent_id: target.agent_id,
            run_id: checkpoint.run_id,
            parent_agent_id,
            parent_revision,
            previous_seq,
            previous_rev: sql_sequence(close.previous.revision)?,
            journal_head: sql_sequence(close.journal_head)?,
            boundary: u8::from(kind == CheckpointKind::Boundary),
            step: sql_sequence(plan.step)?,
            last_step_end_seq: plan.last_step_end.map(sql_sequence).transpose()?,
            model_metrics: plan.model_metrics.as_deref(),
            step_recovery: close.recovery.as_deref(),
            open_model_seq: open.map(|open| sql_sequence(open.model_seq)).transpose()?,
            open_model_outcome: open.map(|open| open.outcome.as_str()),
            open_tools: open.map(|open| open.encode_tools()),
            blocks: pending.blocks,
            block_deadline: pending.deadline,
            block_inbox_wait: pending.inbox_wait.map(u8::from),
            update_model_transport: u8::from(update_model_transport),
            last_model_transport,
            final_seq,
            revision,
            last_outcome: terminal.map(|terminal| terminal.outcome),
            last_reason: terminal.map(|terminal| terminal.reason_text()),
            finished_at: terminal.map(|_| checkpoint.batch.occurred_at),
            subagent_result: child_result.and_then(|result| result.preview.as_deref()),
            answer_seq: child_result.and_then(|result| result.answer_seq),
            context_used: plan.delta.context_used.map(sql_sequence).transpose()?,
            context_archive_seq: plan.context_archive_seq()?,
            tool_sources: close.tool_sources.as_deref(),
            environment_notice_step: close
                .environment_notice_step
                .filter(|_| !releases_lease && !child_dispatch)
                .map(sql_sequence)
                .transpose()?,
        };
        if checkpoint.is_main {
            main_agents.push(projection);
        } else {
            subagents.push(projection);
        }
        let receipt = ReceiptFields::new(&request.rows, close.delivery)?;
        let mut digest = String::with_capacity(64);
        for byte in receipt.digest {
            write!(digest, "{byte:02x}").map_err(|_| StoreError::InconsistentState)?;
        }
        receipts.push(ReceiptSeal {
            session_id: target.session_id,
            agent_id: target.agent_id,
            run_id: checkpoint.run_id,
            token: &request.lease.0,
            source_key: receipt.source_key,
            kind: tail.draft.kind.name(),
            final_seq,
            first_seq: sql_sequence(plan.first_seq)?,
            revision,
            preceding_seq: (previous_seq != 0).then_some(previous_seq),
            digest,
        });
    }

    // Keep the separate tail check for mixed projections, typed outbox
    // deliveries and lease release. Oversized combined packets also use it.
    if main_agents.len() == closes.len() && matches!(group_kind,
        CheckpointKind::Boundary | CheckpointKind::ToolDispatch | CheckpointKind::ToolClose)
    {
        #[derive(Serialize)]
        struct Sealed<'a> {
            #[serde(flatten)]
            agent: &'a AgentProjection<'a>,
            seal: &'a ReceiptSeal<'a>,
        }
        let rows: Vec<_> = main_agents.iter().zip(&receipts)
            .map(|(agent, seal)| Sealed { agent, seal }).collect();
        let payload = serde_json::to_string(&rows).map_err(|_| StoreError::InconsistentState)?;
        let packet = [SEAL_MAIN.len() + product_id.len() + 256, payload.len()];
        if closes.iter().all(|close| close.checkpoint.limits.chunks(&packet, |bytes| *bytes).count() == 1) {
            let result = query(SEAL_MAIN).bind(payload).bind(product_id)
                .execute(&mut *conn).await.map_err(backend)?;
            if result.rows_affected() != 2 * closes.len() as u64 {
                return Err(StoreError::InconsistentState);
            }
            return Ok(());
        }
    }
    let receipts = serde_json::to_string(&receipts).map_err(|_| StoreError::InconsistentState)?;
    let updates = [
        (UPDATE_MAIN_AGENTS, main_agents.as_slice(), 1),
        (UPDATE_SUBAGENTS, subagents.as_slice(), 2),
    ]
    .into_iter()
    .filter(|(_, rows, _)| !rows.is_empty())
    .map(|(sql, rows, rows_per_agent)| {
        let payload = serde_json::to_string(rows).map_err(|_| StoreError::InconsistentState)?;
        Ok((sql, payload, rows.len() as u64 * rows_per_agent))
    })
    .collect::<Result<Vec<_>, StoreError>>()?;
    // Account separately for SQL/protocol overhead and the payload so the
    // chunker's allowance for one large row cannot bypass the packet limit.
    for (sql, payload) in updates
        .iter()
        .map(|(sql, payload, _)| (*sql, payload))
        .chain(std::iter::once((SEAL_RECEIPTS, &receipts)))
        .chain(releases_lease.then_some((RELEASE_LEASES, &receipts)))
    {
        let packet = [sql.len() + product_id.len() + 256, payload.len()];
        if closes.iter().any(|close| {
            close
                .checkpoint
                .limits
                .chunks(&packet, |bytes| *bytes)
                .count()
                != 1
        }) {
            return Err(StoreError::InconsistentState);
        }
    }

    for (sql, payload, expected) in updates {
        let projected = query(sql)
            .bind(payload)
            .bind(product_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        if projected.rows_affected() != expected {
            return Err(StoreError::InconsistentState);
        }
    }
    let sealed = query(SEAL_RECEIPTS)
        .bind(&receipts)
        .bind(product_id)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
    if sealed.rows_affected() != closes.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    if releases_lease {
        let deleted = query(RELEASE_LEASES)
            .bind(receipts)
            .bind(product_id)
            .execute(conn)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() != closes.len() as u64 {
            return Err(StoreError::LeaseDenied);
        }
    }
    Ok(())
}
