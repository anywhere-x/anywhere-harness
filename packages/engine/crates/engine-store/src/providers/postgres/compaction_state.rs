//! PostgreSQL projection state shared by ordinary execution and compaction.

use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgConnection, PgRow};

use crate::store::{
    CompactionState, ReactiveCompaction, RunPurpose, RunVersion, StoreError,
    commit::projection::FoldedRow,
    compaction::usage::RunUsage,
};

use super::run::{Target, optional_unsigned, unsigned};

pub(super) const COLUMNS: &str = "a.run_purpose, a.compaction_count, a.compaction_intent_seq,
    a.reactive_overflow_step, a.reactive_compaction_outcome, a.rewind_seq, a.context_used, a.context_archive_seq";

pub(super) async fn read_state(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    version: RunVersion,
    step: u64,
    open_step: bool,
) -> Result<CompactionState, StoreError> {
    let row = query(&format!(
        "SELECT {COLUMNS} FROM view_agent a WHERE session_id = $1 AND agent_id = $2 AND product_id = $3"
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(connection)
    .await
    .map_err(StoreError::backend)?;
    decode_state(&row, version, step, open_step)
}

pub(super) fn decode_state(
    row: &PgRow, version: RunVersion, step: u64, open_step: bool,
) -> Result<CompactionState, StoreError> {
    let optional = |name: &str| optional_unsigned(row.try_get(name).map_err(StoreError::backend)?);
    CompactionState {
        purpose: RunPurpose::decode(row.try_get("run_purpose").map_err(StoreError::backend)?)?,
        count: unsigned(row.try_get("compaction_count").map_err(StoreError::backend)?)?,
        intent_through: optional("compaction_intent_seq")?,
        reactive: ReactiveCompaction::decode(
            optional("reactive_overflow_step")?,
            row.try_get("reactive_compaction_outcome").map_err(StoreError::backend)?,
        )?,
        rewind_seq: optional("rewind_seq")?,
        context_used: optional("context_used")?,
        context_archive_seq: unsigned(row.try_get("context_archive_seq").map_err(StoreError::backend)?)?,
    }
    .checked_for_run(version, step, open_step)
}

/// Read only on a context addition against a known baseline. PostgreSQL JSONB
/// excludes escaped NULs in otherwise valid request config, so keep JSON as text.
pub(super) async fn fold_run_usage(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    previous: Option<u64>,
    config: Option<&str>,
    rows: &[FoldedRow<'_>],
) -> Result<Option<u64>, StoreError> {
    let tail = match RunUsage::plan(previous, rows, config)? {
        RunUsage::Ready(used) => return Ok(used),
        RunUsage::NeedsModel(tail) => tail,
    };
    let raw: String =
        query_scalar("SELECT config FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3")
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .fetch_one(connection)
            .await
            .map_err(StoreError::backend)?;
    tail.with_config(&raw)
}

/// [`fold_run_usage`]'s configuration read for the members of one commit group.
///
/// The caller already holds every session fence and every agent row (the
/// guard statement locked them), as the per-member read does before it. Each
/// listed member comes back in the order it was asked for, so a configuration
/// is never handed to the next session's member.
pub(super) async fn read_usage_configs(
    connection: &mut PgConnection,
    product_id: &str,
    members: &[Target<'_>],
) -> Result<Vec<String>, StoreError> {
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<(i64, String)> = query_as(
        "WITH wanted AS MATERIALIZED (
            SELECT * FROM unnest($2::text[], $3::text[]) WITH ORDINALITY
                 AS w(session_id, agent_id, pos)
        )
        SELECT wanted.pos, a.config FROM wanted
        JOIN view_agent a ON a.product_id = $1 AND a.session_id = wanted.session_id
          AND a.agent_id = wanted.agent_id AND a.creation_state = 'created'
        ORDER BY wanted.pos",
    )
    .bind(product_id)
    .bind(members.iter().map(|target| target.session_id).collect::<Vec<_>>())
    .bind(members.iter().map(|target| target.agent_id).collect::<Vec<_>>())
    .fetch_all(connection)
    .await
    .map_err(StoreError::backend)?;
    if rows.len() != members.len() {
        return Err(StoreError::InconsistentState);
    }
    let mut configs = Vec::with_capacity(members.len());
    for (index, (pos, config)) in rows.into_iter().enumerate() {
        if pos != index as i64 + 1 || config.is_empty() {
            return Err(StoreError::InconsistentState);
        }
        configs.push(config);
    }
    Ok(configs)
}
