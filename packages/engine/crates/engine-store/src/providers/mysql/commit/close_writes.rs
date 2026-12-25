use std::collections::HashSet;

use sqlx_core::{query::query, query_builder::QueryBuilder};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    RunRowKind, StoreError, delivery::ToolDeliveryAction, journal::JOURNAL_FORMAT_VERSION,
};

use super::super::super::{
    database::backend,
    run_facts::{WriteLimits, append_fact_with_delivery},
    run_state::sql_sequence,
};
use super::{CheckpointKind, ClosePlan, MAX_CLOSES};

const JOURNAL_SQL: &str =
    "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step, source_key,
        occurred_at, format_version, content, content_digest, call_id, commit_first_seq, commit_revision,
        delivery_digest)
     SELECT ?, j.sid, j.aid, j.seq, j.kind, j.rid, j.step, j.source_key, ?, ?, j.content,
            j.content_digest, j.call_id, j.first_seq, j.rev, j.delivery_digest
       FROM JSON_TABLE(?, '$[*]' COLUMNS (
           pos FOR ORDINALITY,
           sid LONGTEXT CHARACTER SET utf8mb4 PATH '$.sid' ERROR ON EMPTY ERROR ON ERROR,
           aid LONGTEXT CHARACTER SET utf8mb4 PATH '$.aid' ERROR ON EMPTY ERROR ON ERROR,
           seq BIGINT PATH '$.seq' ERROR ON EMPTY ERROR ON ERROR,
           kind LONGTEXT CHARACTER SET utf8mb4 PATH '$.kind' ERROR ON EMPTY ERROR ON ERROR,
           rid LONGTEXT CHARACTER SET utf8mb4 PATH '$.rid' ERROR ON EMPTY ERROR ON ERROR,
           step BIGINT PATH '$.step' ERROR ON EMPTY ERROR ON ERROR,
           source_key LONGTEXT CHARACTER SET utf8mb4 PATH '$.source_key' ERROR ON EMPTY ERROR ON ERROR,
           content LONGTEXT CHARACTER SET utf8mb4 PATH '$.content' ERROR ON EMPTY ERROR ON ERROR,
           content_digest LONGTEXT CHARACTER SET utf8mb4 PATH '$.content_digest' ERROR ON EMPTY ERROR ON ERROR,
           call_id LONGTEXT CHARACTER SET utf8mb4 PATH '$.call_id' ERROR ON EMPTY ERROR ON ERROR,
           first_seq BIGINT PATH '$.first_seq' ERROR ON EMPTY ERROR ON ERROR,
           rev BIGINT PATH '$.rev' ERROR ON EMPTY ERROR ON ERROR,
           delivery_digest LONGTEXT CHARACTER SET utf8mb4 PATH '$.delivery_digest' ERROR ON EMPTY ERROR ON ERROR
       )) AS j ORDER BY j.pos";
const TOOL_STATE_SQL: &str = "INSERT INTO view_tool_state (product_id, session_id, agent_id, `key`, value, updated_run, updated_step) ";
const TOOL_STATE_CONFLICT: &str = " AS incoming ON DUPLICATE KEY UPDATE
      value = CASE WHEN CAST(view_tool_state.`key` AS BINARY) = CAST(incoming.`key` AS BINARY)
                   THEN incoming.value END,
      updated_run = incoming.updated_run, updated_step = incoming.updated_step";

// The server caches a statement per SQL text per connection. Carry the row
// count in one bound value, keeping content as text (not a parsed JSON object)
// so the bytes checked by replay and the source-key triggers are unchanged.
#[derive(serde::Serialize)]
struct JournalRow<'a> {
    sid: &'a str,
    aid: &'a str,
    seq: i64,
    kind: &'a str,
    rid: &'a str,
    step: Option<i64>,
    source_key: Option<&'a str>,
    content: &'a str,
    content_digest: &'a str,
    call_id: Option<&'a str>,
    first_seq: Option<i64>,
    rev: Option<i64>,
    delivery_digest: Option<&'a str>,
}

/// The caller holds every session fence and seals the receipts with the final
/// lease check after the remaining projections. Errors abort the outer batch.
pub(super) async fn append_closes(
    conn: &mut MySqlConnection,
    closes: &[ClosePlan<'_>],
) -> Result<(), StoreError> {
    let Some(first) = closes.first() else {
        return Ok(());
    };
    if closes.len() > MAX_CLOSES {
        return Err(StoreError::InconsistentState);
    }
    let product = first.checkpoint.product_id;
    // One post-lock clock statement supplied every member. Bind the original
    // DOUBLE directly so JSON conversion cannot round its fractional seconds.
    let occurred_at = first.checkpoint.batch.occurred_at;
    let mut sessions = HashSet::with_capacity(closes.len());
    let mut journal_rows = Vec::with_capacity(2 * closes.len());
    let mut tool_state = Vec::new();
    for close in closes {
        let checkpoint = &close.checkpoint;
        let plan = &close.plan;
        let request = close.request;
        let target = checkpoint.target;
        let kind = close.kind;
        if !kind.compatible_with(first.kind)
            || checkpoint.product_id != product
            || checkpoint.batch.occurred_at != occurred_at
            || !sessions.insert(target.session_id)
            || request.tail() != kind.tail()
            || request.product_id.as_str() != product
            || request.session_id.as_str() != target.session_id
            || request.agent_id.as_str() != target.agent_id
            || request.run_id.as_str() != checkpoint.run_id
            || plan.open.is_some() != kind.dispatches_tool()
            || plan.terminal.is_some() != kind.terminal()
            || plan.delta.workspaces.is_some()
        {
            return Err(StoreError::InconsistentState);
        }
        let delivery = child_dispatch_digest(close)?;
        match (kind, plan.rows.as_slice()) {
            (CheckpointKind::ChildDispatch, _) if delivery.is_some() => {}
            (
                CheckpointKind::TextTerminal | CheckpointKind::ChildTerminal,
                [start, model, step, end],
            ) if checkpoint.is_main == (kind == CheckpointKind::TextTerminal)
                && request.closes_text_step()
                && start.draft.kind == RunRowKind::StepStarted
                && model.draft.kind == RunRowKind::ModelCall
                && step.draft.kind == RunRowKind::StepEnded
                && end.draft.kind == RunRowKind::RunEnded => {}
            (CheckpointKind::InboxPark, [start, model, dispatch, wait])
                if checkpoint.is_main
                    && super::single_dispatch(start.draft, model.draft, dispatch.draft)
                    && wait.draft.kind == RunRowKind::WaitStarted
                    && wait.draft.content["lease_released"] == true => {}
            (CheckpointKind::ToolDispatch, [start, model, tool])
                if start.draft.kind == RunRowKind::StepStarted
                    && model.draft.kind == RunRowKind::ModelCall
                    && tool.draft.kind == RunRowKind::ToolDispatched => {}
            (CheckpointKind::Boundary, [notice])
                if notice.draft.kind == RunRowKind::BoundaryNotice => {}
            (CheckpointKind::Boundary, [tools, notice])
                if tools.draft.kind == RunRowKind::ToolsResolved
                    && notice.draft.kind == RunRowKind::BoundaryNotice => {}
            (CheckpointKind::ToolClose, [tool, end])
                if tool.draft.kind == RunRowKind::ToolEnded
                    && tool.call_id.is_some()
                    && tool.background_process.is_none()
                    && end.draft.kind == RunRowKind::StepEnded
                    && plan.last_step_end == Some(end.seq) => {}
            _ => return Err(StoreError::InconsistentState),
        }

        for row in &plan.rows {
            let mut fact = row.journal_fact(checkpoint.batch.first_seq, checkpoint.batch.version, checkpoint.catalogue_facts);
            fact.delivery_digest = delivery
                .filter(|(dispatch_seq, _)| *dispatch_seq == row.seq)
                .map(|(_, digest)| digest);
            let (first_seq, revision) = fact.batch.unzip();
            let journal_row = JournalRow {
                sid: target.session_id,
                aid: target.agent_id,
                seq: sql_sequence(row.seq)?,
                kind: fact.kind,
                rid: checkpoint.run_id,
                step: fact.step.map(sql_sequence).transpose()?,
                source_key: fact.source_key,
                content: fact.content,
                content_digest: fact.digest,
                call_id: fact.call_id,
                first_seq: first_seq.map(sql_sequence).transpose()?,
                rev: revision.map(sql_sequence).transpose()?,
                delivery_digest: fact.delivery_digest,
            };
            let encoded = serde_json::to_string(&journal_row).map_err(|_| StoreError::InconsistentState)?;
            journal_rows.push((encoded, target, checkpoint.run_id, row.seq, fact));
        }
        plan.collect_tool_puts(target.session_id, target.agent_id, &mut tool_state)?;
    }

    let tool_state_bytes = if tool_state.is_empty() {
        0
    } else {
        TOOL_STATE_SQL.len()
            + TOOL_STATE_CONFLICT.len()
            + tool_state
                .iter()
                .map(|row| {
                    product.len()
                        + row.session_id.len()
                        + row.agent_id.len()
                        + row.key.len()
                        + row.value.len()
                        + row.updated_run.len()
                        + 96
                })
                .sum::<usize>()
    };
    for close in closes {
        let limits = close.checkpoint.limits;
        require_packet(limits, tool_state_bytes)?;
        if limits.chunks(&tool_state, |_| 0).nth(1).is_some() {
            return Err(StoreError::InconsistentState);
        }
    }

    // Count escaped bytes rather than the original bodies. Splitting the
    // array never releases the session fences or commits a partial batch.
    let overhead = JOURNAL_SQL.len() + product.len() + 128;
    let budget = first.checkpoint.limits.reserve(overhead + 2);
    for chunk in budget.chunks(&journal_rows, |row| row.0.len() + 1) {
        // The chunker permits a single oversize item. Bind that fact directly:
        // its raw content can fit even when the JSON string is too large.
        if let [(_, target, run_id, seq, fact)] = chunk {
            let raw_bytes = product.len() + target.session_id.len() + target.agent_id.len()
                + run_id.len() + fact.kind.len() + fact.content.len() + fact.digest.len()
                + fact.source_key.map_or(0, str::len) + fact.call_id.map_or(0, str::len)
                + fact.delivery_digest.map_or(0, str::len) + 160;
            require_packet(first.checkpoint.limits, raw_bytes)?;
            append_fact_with_delivery(conn, *target, product, run_id, *seq, occurred_at, *fact).await?;
            continue;
        }
        let journal = super::super::commit_projection::json_array(chunk.iter().map(|row| row.0.as_str()));
        for close in closes {
            require_packet(close.checkpoint.limits, overhead + journal.len())?;
        }
        // Journal triggers register both the source key and the tool result identity.
        let inserted = query(JOURNAL_SQL)
            .bind(product)
            .bind(occurred_at)
            .bind(JOURNAL_FORMAT_VERSION)
            .bind(journal)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }

    if !tool_state.is_empty() {
        let mut statement = QueryBuilder::<MySql>::new(TOOL_STATE_SQL);
        statement.push_values(&tool_state, |mut out, row| {
            out.push_bind(product)
                .push_bind(row.session_id)
                .push_bind(row.agent_id)
                .push_bind(row.key)
                .push_bind(row.value.as_str())
                .push_bind(row.updated_run)
                .push_bind(row.updated_step);
        });
        // Keep the same byte-exact key comparison as tool_state::put.
        // A digest collision yields NULL and strict mode rejects the statement.
        statement.push(TOOL_STATE_CONFLICT);
        statement.build().execute(conn).await.map_err(backend)?;
    }
    Ok(())
}

/// Bind the typed declaration to the only dispatch in this checkpoint.
pub(super) fn child_dispatch_digest<'a>(
    close: &'a ClosePlan<'_>,
) -> Result<Option<(u64, &'a str)>, StoreError> {
    let Some(delivery) = close.delivery else {
        return if close.kind == CheckpointKind::ChildDispatch {
            Err(StoreError::InconsistentState)
        } else {
            Ok(None)
        };
    };
    let [start, model, dispatch, result, end] = close.plan.rows.as_slice() else {
        return Err(StoreError::InconsistentState);
    };
    if close.kind != CheckpointKind::ChildDispatch
        || !close.checkpoint.is_main
        || !matches!(&delivery.action, ToolDeliveryAction::CreateSubagent(_))
        || !super::single_dispatch(start.draft, model.draft, dispatch.draft)
        || dispatch.draft.source_key != delivery.source_key
        || dispatch.call_id != Some(delivery.call_id.as_str())
        || delivery
            .child_id
            .as_deref()
            .is_none_or(|child| dispatch.draft.content["child_agent_id"].as_str() != Some(child))
        || result.draft.kind != RunRowKind::ToolEnded
        || result.call_id != dispatch.call_id
        || result.draft.content["outcome"] != "completed"
        || end.draft.kind != RunRowKind::StepEnded
        || end.draft.content["outcome"] != "completed"
        || close.plan.last_step_end != Some(end.seq)
        || close
            .plan
            .rows
            .iter()
            .any(|row| row.background_process.is_some())
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(Some((dispatch.seq, delivery.digest.as_str())))
}

fn require_packet(limits: WriteLimits, bytes: usize) -> Result<(), StoreError> {
    // The ordinary writer admits an oversized first row so it can try a
    // single-row statement. A zero-byte first item also checks that exception.
    if limits.chunks(&[0, bytes], |size| *size).nth(1).is_some() {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}
