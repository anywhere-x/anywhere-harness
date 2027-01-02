use std::{num::NonZeroU64, time::Instant};

use serde_json::{Map, Value};
use sqlx_core::{query::query, query_builder::QueryBuilder, query_scalar::query_scalar, row::Row};
use sqlx_mysql::{MySql, MySqlConnection, MySqlRow};

use crate::store::{
    CompactionState, LeaseToken, ReactiveCompaction, RunPurpose, RunVersion, StoreError,
    commit::projection::{OpenPointers, decode_last_model_transport},
};

use super::{database::{backend, comparison_now, db_now, require_unarchived}, run_facts::WriteLimits};

#[derive(Clone, Copy)]
pub(super) struct Target<'a> {
    pub(super) session_id: &'a str,
    pub(super) agent_id: &'a str,
}

pub(super) struct AgentState {
    pub(super) product_id: String,
    pub(super) status: String,
    pub(super) run_id: Option<String>,
    pub(super) step: u64,
    pub(super) environment_notice_step: Option<u64>,
    pub(super) version: RunVersion,
    pub(super) config_seq: u64,
    pub(super) mcp_config_source: Option<NonZeroU64>,
    pub(super) context_used: Option<u64>,
    pub(super) model_metrics: Option<String>,
    pub(super) context_archive_seq: u64,
    pub(super) open_model_seq: Option<u64>,
    pub(super) last_step_end_seq: Option<u64>,
    pub(super) step_recovery: Option<String>,
    pub(super) parent_agent_id: Option<String>,
    pub(super) last_outcome: Option<String>,
}

macro_rules! no_step_recovery {
    () => { "CAST(NULL AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci" };
}
pub(super) use no_step_recovery;

macro_rules! agent_state_columns {
    () => { agent_state_columns!("step_recovery") };
    ($recovery:expr) => { agent_state_columns!($recovery, "") };
    ($recovery:expr, $scope:literal) => { concat!(
        $scope, "status COLLATE utf8mb4_0900_ai_ci AS status, ",
        $scope, "run_id COLLATE utf8mb4_0900_ai_ci AS run_id, ",
        $scope, "step, ", $scope, "rev, ", $scope, "folded_through, ", $scope, "config_seq, ",
        $scope, "model_metrics, ", $scope, "context_used, ", $scope, "context_archive_seq, ", $scope, "open_model_seq, ",
        $scope, "last_step_end_seq, ", $scope, "environment_notice_step,
         JSON_VALUE(", $scope, "config_sources, '$.mcps' RETURNING SIGNED ERROR ON ERROR) AS mcp_config_source, ",
        $scope, "parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id, ",
        $scope, "last_outcome COLLATE utf8mb4_0900_ai_ci AS last_outcome, ",
        $scope, "product_id COLLATE utf8mb4_0900_ai_ci AS product_id, ",
        $recovery, " AS step_recovery"
    ) };
}
pub(super) use agent_state_columns;

macro_rules! active_run_card_sql {
    ($product:literal, $session:literal, $agent:literal, $key_hash:literal, $key:literal, $run:literal, $tail:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM view_timeline AS card
             WHERE card.product_id = ", $product, " AND card.session_id = ", $session,
            " AND card.agent_id = ", $agent, "
               AND card.entry_key_digest = UNHEX(SHA2(CAST(", $key_hash, " AS BINARY), 256))
               AND card.entry_key = ", $key, " AND card.kind = 'run' AND card.run_id = ", $run, "
               AND card.idx = 0 AND card.seq = card.last_seq AND card.seq <= ", $tail, "
               AND JSON_EXTRACT(card.payload, '$.ended_at') IS NULL)"
        )
    };
}
pub(super) use active_run_card_sql;

macro_rules! agent_state_sql {
    ($locking:literal, $recovery:expr $(, $extra:expr)?) => {
        concat!(
            "SELECT ", agent_state_columns!($recovery),
            $($extra,)?
            " FROM view_agent WHERE session_id = ? AND agent_id = ? AND creation_state = 'created'",
            $locking
        )
    };
}

pub(super) async fn read_product_agent_state(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<AgentState, StoreError> {
    // Stop and block settlement both use recovery from the locked running agent.
    let sql = agent_state_sql!(" AND product_id = ? FOR UPDATE",
        "CASE WHEN status = 'running' THEN step_recovery END");
    load_agent_state(conn, target, product_id, sql).await
}

pub(super) async fn lock_product_agent_metadata(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<AgentState, StoreError> {
    let sql = agent_state_sql!(" AND product_id = ? FOR UPDATE", no_step_recovery!());
    load_agent_state(conn, target, product_id, sql).await
}

pub(super) struct IntakeBasis {
    pub(super) empty_snapshot: bool,
    pub(super) parent_revision: Option<i64>,
    pub(super) config: Option<String>,
    pub(super) occurred_at: f64,
    pub(super) packet: i64,
    pub(super) session_head: Option<u64>,
}

impl IntakeBasis {
    fn from_row(row: &MySqlRow) -> Result<Self, StoreError> {
        Ok(Self {
            empty_snapshot: row.try_get("intake_empty_snapshot").map_err(backend)?,
            parent_revision: row.try_get("intake_parent_rev").map_err(backend)?,
            config: row.try_get("intake_config").map_err(backend)?,
            occurred_at: row.try_get("intake_at").map_err(backend)?,
            packet: row.try_get("intake_packet").map_err(backend)?,
            session_head: optional_unsigned(row.try_get("session_head").map_err(backend)?)?,
        })
    }
}

macro_rules! intake_parent_revision {
    () => { "CASE WHEN a.parent_agent_id IS NOT NULL THEN (
        SELECT p.rev FROM view_agent AS p WHERE p.product_id = a.product_id
          AND p.main_session_id = a.session_id AND p.agent_id = a.parent_agent_id
          AND p.creation_state = 'created' AND p.parent_agent_id IS NULL
    ) END AS intake_parent_rev" };
}
pub(super) use intake_parent_revision;

macro_rules! intake_basis_columns {
    ($config:literal, $head_prefix:literal, $head_suffix:literal) => { concat!(
        $config, " AS intake_config, ", $crate::providers::mysql::database::db_now!(),
        " AS intake_at, CAST(@@SESSION.max_allowed_packet AS SIGNED) AS intake_packet, ", $head_prefix, "
         (SELECT main.journal_head FROM view_agent AS main
          WHERE main.product_id = a.product_id AND main.main_session_id = a.session_id
            AND main.parent_agent_id IS NULL AND main.creation_state = 'created')", $head_suffix, " AS session_head, ",
        $crate::providers::mysql::run_state::intake_parent_revision!()
    ) };
}
pub(super) use intake_basis_columns;

macro_rules! claim_head_columns {
    () => { concat!(
        $crate::providers::mysql::run_state::agent_state_columns!(
            "CASE WHEN a.status = 'running' AND a.blocks IS NULL THEN a.step_recovery END", "a."),
        $crate::providers::mysql::run_state::snapshot_columns!(" AND a.blocks IS NULL"),
        ", CASE WHEN a.status = 'running' AND a.blocks IS NULL THEN ",
        $crate::providers::mysql::run_state::active_run_card_sql!(
            "a.product_id", "a.session_id", "a.agent_id", "a.run_id", "a.run_id", "a.run_id", "a.folded_through"
        ), " END AS active_run_card,
         CASE WHEN a.status = 'idle' THEN
           NOT EXISTS (SELECT 1 FROM view_context c WHERE c.product_id = a.product_id
             AND c.session_id = a.session_id AND c.agent_id = a.agent_id AND c.state = 'active')
           AND NOT EXISTS (SELECT 1 FROM view_tool_state t WHERE t.product_id = a.product_id
             AND t.session_id = a.session_id AND t.agent_id = a.agent_id)
         ELSE FALSE END AS intake_empty_snapshot, ",
        $crate::providers::mysql::run_state::intake_basis_columns!(
            "CASE WHEN a.status = 'idle' THEN a.config END", "CASE WHEN a.status = 'idle' THEN", " END"
        )
    ) };
}
pub(super) use claim_head_columns;

macro_rules! snapshot_columns {
    ($ready:literal) => { concat!(
        ", a.blocks IS NOT NULL AS has_pending,
         CASE WHEN a.status = 'running'", $ready, " THEN a.config END AS config,
         CASE WHEN a.status = 'running'", $ready, " THEN a.tool_sources END AS tool_sources,
         a.open_model_outcome COLLATE utf8mb4_0900_ai_ci AS open_model_outcome,
         CASE WHEN a.status = 'running'", $ready, " AND a.open_model_seq IS NOT NULL
              THEN a.open_tools END AS open_tools,
         a.run_purpose COLLATE utf8mb4_0900_ai_ci AS run_purpose,
         a.compaction_count, a.compaction_intent_seq, a.reactive_overflow_step, a.rewind_seq,
         a.reactive_compaction_outcome COLLATE utf8mb4_0900_ai_ci AS reactive_compaction_outcome,
         CASE WHEN a.status = 'running'", $ready, " THEN a.last_model_transport END AS last_model_transport"
    ) };
}
pub(super) use snapshot_columns;

macro_rules! locked_intake_sql {
    ($hint:literal, $config:literal, $columns:expr, $joins:expr, $tail:literal) => { concat!(
        "SELECT /*+ JOIN_FIXED_ORDER() ", $hint, " */ l.expires_at - ",
        $crate::providers::mysql::database::comparison_now!(),
        " AS remaining, a.agent_id IS NOT NULL AS has_agent, ",
        $crate::providers::mysql::run_state::agent_state_columns!(
            $crate::providers::mysql::run_state::no_step_recovery!(), "a."),
        ", FALSE AS intake_empty_snapshot, ",
        $crate::providers::mysql::run_state::intake_basis_columns!(
            $config, "CASE WHEN a.parent_agent_id IS NULL THEN a.journal_head ELSE", " END"),
        $columns,
        " FROM lease AS l
          LEFT JOIN view_agent AS a ON a.product_id = l.product_id
            AND a.session_id = l.session_id AND a.agent_id = l.agent_id AND a.creation_state = 'created'",
        $joins, " WHERE l.session_id = ? AND l.agent_id = ? AND l.token = ?", $tail
    ) };
}
pub(super) use locked_intake_sql;

pub(super) async fn lock_intake_state(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<(AgentState, IntakeBasis), StoreError> {
    let started = Instant::now();
    let row = query(locked_intake_sql!("", "a.config", "", "", " FOR UPDATE OF l, a"))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    decode_locked_intake_state(conn, target, token, started, row.as_ref()).await
}

pub(super) async fn decode_locked_intake_state(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    token: &LeaseToken,
    started: Instant,
    row: Option<&MySqlRow>,
) -> Result<(AgentState, IntakeBasis), StoreError> {
    // If a row wait consumes the sampled lease margin, take a fresh clock
    // sample after the locks are held.
    let Some(row) = row else {
        require_unarchived(conn, target.session_id).await?;
        return Err(StoreError::LeaseDenied);
    };
    let remaining: f64 = row.try_get("remaining").map_err(backend)?;
    if !remaining.is_finite() || remaining <= started.elapsed().as_secs_f64() {
        // Read the locked row with a clock sample taken after the wait.
        let current = query_scalar::<MySql, bool>(concat!(
            "SELECT expires_at > ", comparison_now!(),
            " FROM lease WHERE session_id = ? AND agent_id = ? AND token = ? FOR SHARE"
        ))
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(&token.0)
        .fetch_optional(conn)
        .await
        .map_err(backend)?;
        if current != Some(true) {
            return Err(StoreError::LeaseDenied);
        }
    }
    if !row.try_get::<bool, _>("has_agent").map_err(backend)? {
        return Err(StoreError::AgentNotFound);
    }
    Ok((decode_agent_state(row)?, IntakeBasis::from_row(row)?))
}

pub(super) async fn read_product_agent_state_in_snapshot(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<AgentState, StoreError> {
    let sql = agent_state_sql!(" AND product_id = ?", no_step_recovery!());
    load_agent_state(conn, target, product_id, sql).await
}

/// The projection for a cold Run snapshot, with payloads kept out of lean agent reads.
pub(super) struct RunSnapshotHead {
    pub(super) state: AgentState,
    pub(super) session_head: Option<u64>,
    pub(super) active_run_card: Option<bool>,
    pub(super) intake_basis: Option<IntakeBasis>,
    row: MySqlRow,
}

impl RunSnapshotHead {
    pub(super) fn has_pending(&self) -> Result<bool, StoreError> {
        self.row.try_get("has_pending").map_err(backend)
    }

    pub(super) fn open_pointers(&self) -> Result<Option<OpenPointers>, StoreError> {
        decode_open_pointers(&self.row, &self.state)
    }

    pub(super) fn compaction(&self) -> Result<CompactionState, StoreError> {
        decode_compaction_state(
            &self.row,
            self.state.version,
            self.state.step,
            self.state.open_model_seq.is_some(),
        )
    }

    pub(super) fn rewind_seq(&self) -> Result<Option<u64>, StoreError> {
        let seq = optional_unsigned(self.row.try_get("rewind_seq").map_err(backend)?)?;
        if seq.is_some_and(|seq| seq == 0 || seq > self.state.version.journal_seq) {
            return Err(StoreError::InconsistentState);
        }
        Ok(seq)
    }

    /// The agent's persisted configuration for a snapshot read, present
    /// exactly when the agent has a configuration position: a Run started by
    /// a machine delivery before any product input declared a configuration
    /// (D-07) has none. A configuration without a position, or a position
    /// without its configuration, is a damaged row.
    pub(super) fn config_declaration(&self) -> Result<Option<Map<String, Value>>, StoreError> {
        let raw: Option<&str> = self.row.try_get("config").map_err(backend)?;
        if raw.is_some() != (self.state.config_seq != 0) {
            return Err(StoreError::InconsistentState);
        }
        raw.map(serde_json::from_str)
            .transpose()
            .map_err(|_| StoreError::InconsistentState)
    }

    pub(super) fn tool_sources_summary(&self) -> Result<Option<&str>, StoreError> {
        self.row.try_get("tool_sources").map_err(backend)
    }

    pub(super) fn last_model_transport(&self, run_id: &str) -> Result<Option<Value>, StoreError> {
        decode_last_model_transport(
            run_id,
            self.row.try_get("last_model_transport").map_err(backend)?,
        )
    }
}

pub(super) enum SnapshotHeadRead {
    Claim,
    Recovery,
    SubjectSpan,
}

pub(super) async fn read_run_snapshot_head(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    read: SnapshotHeadRead,
) -> Result<RunSnapshotHead, StoreError> {
    // The separately acquired lease uses the same head as the combined claim.
    // Read-only snapshots can also describe a blocked Run.
    const SCOPE: &str = " FROM view_agent AS a WHERE a.product_id = ? AND a.session_id = ?
        AND a.agent_id = ? AND a.creation_state = 'created'";
    macro_rules! snapshot_sql {
        ($recovery:expr) => { concat!("SELECT ", agent_state_columns!($recovery, "a."), snapshot_columns!("")) };
    }
    let locking = matches!(read, SnapshotHeadRead::Claim);
    let projection = match read {
        SnapshotHeadRead::Claim => concat!("SELECT ", claim_head_columns!()),
        SnapshotHeadRead::Recovery => snapshot_sql!("a.step_recovery"),
        SnapshotHeadRead::SubjectSpan => snapshot_sql!(no_step_recovery!()),
    };
    let sql = format!("{projection}{SCOPE}{}", if locking { " FOR UPDATE OF a" } else { "" });
    let row = query(&sql)
        .bind(product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    if locking {
        return head_from_claim_row(row);
    }
    let state = decode_agent_state(&row)?;
    Ok(RunSnapshotHead { state, session_head: None, active_run_card: None, intake_basis: None, row })
}

pub(super) fn head_from_guard_row(row: MySqlRow) -> Result<RunSnapshotHead, StoreError> {
    let state = decode_agent_state(&row)?;
    let session_head = optional_unsigned(row.try_get("session_head").map_err(backend)?)?;
    Ok(RunSnapshotHead { state, session_head, active_run_card: None, intake_basis: None, row })
}

pub(super) fn head_from_claim_row(row: MySqlRow) -> Result<RunSnapshotHead, StoreError> {
    let state = decode_agent_state(&row)?;
    let active_run_card = row.try_get("active_run_card").map_err(backend)?;
    let intake_basis = if state.status == "idle" {
        Some(IntakeBasis::from_row(&row)?)
    } else {
        None
    };
    let session_head = intake_basis.as_ref().and_then(|basis| basis.session_head);
    if state.status == "idle" && session_head.is_none() {
        return Err(StoreError::InconsistentState);
    }
    Ok(RunSnapshotHead { state, session_head, active_run_card, intake_basis, row })
}

async fn load_agent_state(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    statement: &str,
) -> Result<AgentState, StoreError> {
    let row = query(statement)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(product_id)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    decode_agent_state(&row)
}

pub(super) fn decode_agent_state(row: &MySqlRow) -> Result<AgentState, StoreError> {
    let seq = |name| unsigned(row.try_get(name).map_err(backend)?);
    let optional = |name| optional_unsigned(row.try_get(name).map_err(backend)?);
    let journal_seq = seq("folded_through")?;
    let config_seq = seq("config_seq")?;
    let open_model_seq = optional("open_model_seq")?;
    let last_step_end_seq = optional("last_step_end_seq")?;
    if journal_seq == 0
        || config_seq > journal_seq
        || [open_model_seq, last_step_end_seq]
            .into_iter()
            .flatten()
            .any(|seq| seq == 0 || seq > journal_seq)
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(AgentState {
        product_id: row.try_get("product_id").map_err(backend)?,
        status: row.try_get("status").map_err(backend)?,
        run_id: row.try_get("run_id").map_err(backend)?,
        step: seq("step")?,
        environment_notice_step: optional("environment_notice_step")?,
        version: RunVersion {
            revision: seq("rev")?,
            journal_seq,
        },
        config_seq,
        mcp_config_source: decode_mcp_config_source(row, config_seq)?,
        context_used: optional("context_used")?,
        model_metrics: row.try_get("model_metrics").map_err(backend)?,
        context_archive_seq: unsigned(row.try_get("context_archive_seq").map_err(backend)?)?,
        open_model_seq,
        last_step_end_seq,
        step_recovery: row.try_get("step_recovery").map_err(backend)?,
        parent_agent_id: row.try_get("parent_agent_id").map_err(backend)?,
        last_outcome: row.try_get("last_outcome").map_err(backend)?,
    })
}

pub(super) fn decode_mcp_config_source(
    row: &MySqlRow,
    config_seq: u64,
) -> Result<Option<NonZeroU64>, StoreError> {
    optional_unsigned(row.try_get("mcp_config_source").map_err(backend)?)?
        .map(|seq| {
            NonZeroU64::new(seq)
                .filter(|seq| seq.get() <= config_seq)
                .ok_or(StoreError::InconsistentState)
        })
        .transpose()
}

/// Read the recovery projection and rewind coordinate in the caller's snapshot.
pub(super) async fn read_compaction_state(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    version: RunVersion,
    step: u64,
    has_open_model: bool,
) -> Result<CompactionState, StoreError> {
    let row = query(
        "SELECT a.run_purpose COLLATE utf8mb4_0900_ai_ci AS run_purpose, a.compaction_count,
                a.compaction_intent_seq, a.reactive_overflow_step,
                a.reactive_compaction_outcome COLLATE utf8mb4_0900_ai_ci AS reactive_compaction_outcome,
                a.rewind_seq, a.context_used, a.context_archive_seq
         FROM view_agent AS a WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    decode_compaction_state(&row, version, step, has_open_model)
}

fn decode_compaction_state(
    row: &MySqlRow,
    version: RunVersion,
    step: u64,
    has_open_model: bool,
) -> Result<CompactionState, StoreError> {
    let optional = |name| optional_unsigned(row.try_get(name).map_err(backend)?);
    CompactionState {
        purpose: RunPurpose::decode(row.try_get("run_purpose").map_err(backend)?)?,
        count: unsigned(row.try_get("compaction_count").map_err(backend)?)?,
        intent_through: optional("compaction_intent_seq")?,
        reactive: ReactiveCompaction::decode(
            optional("reactive_overflow_step")?,
            row.try_get("reactive_compaction_outcome").map_err(backend)?,
        )?,
        rewind_seq: optional("rewind_seq")?,
        context_used: optional("context_used")?,
        context_archive_seq: unsigned(row.try_get("context_archive_seq").map_err(backend)?)?,
    }
    .checked_for_run(version, step, has_open_model)
}

/// The shared active-Run guard (`store::run::require_active_run`).
pub(super) fn require_active(state: &AgentState, run_id: &str) -> Result<(), StoreError> {
    crate::store::run::require_active_run(&state.status, state.run_id.as_deref(), run_id)
}

pub(super) async fn read_open_pointers(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
) -> Result<Option<OpenPointers>, StoreError> {
    if state.open_model_seq.is_none() {
        return Ok(None);
    }
    let row = query(
        "SELECT open_model_outcome COLLATE utf8mb4_0900_ai_ci AS open_model_outcome, open_tools
         FROM view_agent WHERE session_id = ? AND agent_id = ? AND product_id = ?",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&state.product_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    decode_open_pointers(&row, state)
}

fn decode_open_pointers(
    row: &MySqlRow,
    state: &AgentState,
) -> Result<Option<OpenPointers>, StoreError> {
    if state.open_model_seq.is_none() {
        return Ok(None);
    }
    crate::store::run::decode_open_pointers(
        state.open_model_seq,
        row.try_get("open_model_outcome").map_err(backend)?,
        row.try_get("open_tools").map_err(backend)?,
        state.step,
        state.version.journal_seq,
    )
}

pub(super) async fn insert_intake_context(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    contexts: &[(u64, Value)],
    limits: WriteLimits,
) -> Result<(), StoreError> {
    let messages = contexts.iter().map(|(seq, message)| {
        Ok((sql_sequence(*seq)?, format!("ctx:{seq}:0"), message.to_string()))
    }).collect::<Result<Vec<_>, StoreError>>()?;
    for chunk in limits.chunks(&messages, |(_, key, raw)| {
        product_id.len() + target.session_id.len() + target.agent_id.len() + key.len() + raw.len() + 96
    }) {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message) ",
        );
        statement.push_values(chunk, |mut row, (seq, key, message)| {
            row.push_bind(product_id)
                .push_bind(target.session_id)
                .push_bind(target.agent_id)
                .push_bind(*seq)
                .push_bind(0_i64)
                .push_bind(key.as_str())
                .push_bind(*seq)
                .push_bind(message.as_str());
        });
        let inserted = statement.build().execute(&mut *conn).await.map_err(backend)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

pub(super) async fn db_time(conn: &mut MySqlConnection) -> Result<f64, StoreError> {
    query_scalar(concat!("SELECT ", db_now!()))
        .fetch_one(conn)
        .await
        .map_err(backend)
}

pub(super) fn sql_sequence(sequence: u64) -> Result<i64, StoreError> {
    i64::try_from(sequence).map_err(|_| StoreError::InconsistentState)
}

pub(super) fn unsigned(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::InconsistentState)
}

pub(super) fn optional_unsigned(value: Option<i64>) -> Result<Option<u64>, StoreError> {
    value.map(unsigned).transpose()
}
