use sqlx_core::{query::query, query_as::query_as, row::Row};
use sqlx_mysql::{MySqlConnection, MySqlRow};

use crate::store::{
    BlockPatrolChange, StoreError,
    blocking::projection::{
        InboxWaitAttempt, InboxWaitCandidate, InboxWaitPointers, InboxWaitStep,
        retry_expired_inbox_wait,
    },
};

use super::{MysqlProvider, Target, WriteStage, backend, end_pending_at};
use super::super::delivery_intake::inbox_has_content;
use super::super::run_state::{AgentState, decode_agent_state};

pub(super) async fn resolve(
    provider: &MysqlProvider,
    product_id: &str,
    target: Target<'_>,
) -> Result<Option<BlockPatrolChange>, StoreError> {
    retry_expired_inbox_wait(|step| attempt(provider, product_id, target, step)).await
}

async fn attempt(
    provider: &MysqlProvider,
    product_id: &str,
    target: Target<'_>,
    expected_step: Option<InboxWaitStep>,
) -> Result<InboxWaitAttempt, StoreError> {
    let mut stage = WriteStage::default();
    let result = provider.bounded(async {
        let mut conn = provider.checkout().await?;
        let ready = probe(&mut conn, product_id, target).await?;
        let Some(ready) = ready.filter(|ready| ready.matches_step(expected_step.as_ref())) else {
            conn.finish_autocommit_read().await?;
            return Ok(InboxWaitAttempt::NoChange);
        };
        // The probe already saw a live wait. One statement now locks the session
        // main row and re-reads that agent and its open step.
        let mut conn = provider.begin_write_on(conn).await?;
        let outcome = settle(&mut conn, product_id, target, &ready).await?;
        stage.commit(conn, matches!(&outcome, InboxWaitAttempt::Resolved(_))).await?;
        Ok(outcome)
    }).await;
    stage.classify(result)
}

async fn probe(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
) -> Result<Option<InboxWaitCandidate>, StoreError> {
    type ProbeRow = (String, Option<i64>, Option<String>, Option<String>, i64, i64, f64);
    let row: Option<ProbeRow> = query_as(concat!(
        "SELECT a.run_id COLLATE utf8mb4_0900_ai_ci, a.open_model_seq,
                a.open_model_outcome COLLATE utf8mb4_0900_ai_ci, a.open_tools,
                a.step, a.folded_through, ", super::comparison_now!(),
        " FROM view_agent AS a
         WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ? AND a.run_id IS NOT NULL
           AND a.creation_state = 'created' AND a.status = 'running'
           AND a.block_inbox_wait = TRUE AND a.blocks IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)
           AND ", inbox_has_content!("a.session_id", "a.agent_id", "a.product_id")
    )).bind(target.session_id).bind(target.agent_id).bind(product_id).fetch_optional(conn).await.map_err(backend)?;
    let Some((run_id, model_seq, outcome, tools, step, through, now)) = row else { return Ok(None) };
    let open = InboxWaitPointers { model_seq, outcome, tools, step, through }.decode()?
        .ok_or(StoreError::InconsistentState)?;
    InboxWaitCandidate::from_open(run_id, &open, now)
}

struct LockedWait {
    state: AgentState,
    run_id: String,
    open: Option<crate::store::commit::projection::OpenPointers>,
    session_head: u64,
}

async fn settle(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
    ready: &InboxWaitCandidate,
) -> Result<InboxWaitAttempt, StoreError> {
    let Some(locked) = lock_waiting_agent(conn, product_id, target).await? else {
        return Ok(InboxWaitAttempt::NoChange);
    };
    if !ready.is_current(Some(&locked.run_id), locked.open.as_ref()) {
        return Ok(InboxWaitAttempt::NoChange);
    }
    // The guard waited on the session row. A non-locking read inside that
    // statement misses a commit from the wait. This statement starts after the
    // lock: a block, a withdrawal, or an expiry that landed during the wait is
    // visible here. A block refuses the write (AR-03).
    let (now, compare_at, packet, archived, has_input): (f64, f64, i64, bool, bool) = query_as(concat!(
        "SELECT ", super::db_now!(), ", ", super::comparison_now!(), ",
                CAST(@@SESSION.max_allowed_packet AS SIGNED),
                EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND product_id = ?),
                IF(", inbox_has_content!("?", "?", "?"), ", TRUE, FALSE)",
    ))
    .bind(target.session_id)
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if archived { return Err(StoreError::SessionArchived); }
    if !has_input { return Ok(InboxWaitAttempt::NoChange); }
    let Some(end) = ready.block.inbox_resolution(compare_at) else {
        return Ok(ready.expired());
    };
    let open = locked.open.ok_or(StoreError::InconsistentState)?;
    let clock = super::super::commit::Settlement {
        now, compare_at, limits: super::super::run_facts::WriteLimits::for_packet(packet)?,
    };
    let version = end_pending_at(
        conn, target, &locked.state, &ready.block, &end, Some((locked.session_head, open, clock)),
    ).await?;
    let wake = super::find_product_target(conn, product_id, target.session_id, target.agent_id).await?.is_some();
    Ok(InboxWaitAttempt::Resolved(BlockPatrolChange {
        session_id: target.session_id.to_owned(), agent_id: target.agent_id.to_owned(),
        product_id: product_id.to_owned(), version, wake,
    }))
}

async fn lock_waiting_agent(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
) -> Result<Option<LockedWait>, StoreError> {
    let row = query(
        "SELECT /*+ JOIN_FIXED_ORDER() */
                m.agent_id IS NOT NULL AS main_present,
                m.journal_head AS session_head,
                (a.run_id IS NOT NULL AND a.status = 'running' AND a.block_inbox_wait IS TRUE
                 AND a.blocks IS NOT NULL) IS TRUE AS has_agent,
                a.status COLLATE utf8mb4_0900_ai_ci AS status,
                a.run_id COLLATE utf8mb4_0900_ai_ci AS run_id,
                a.step, a.rev, a.folded_through, a.config_seq, a.context_used, a.model_metrics, a.context_archive_seq, a.open_model_seq,
                a.last_step_end_seq, a.environment_notice_step, IF(a.block_inbox_wait, a.step_recovery, NULL) AS step_recovery,
                JSON_VALUE(a.config_sources, '$.mcps' RETURNING SIGNED ERROR ON ERROR) AS mcp_config_source,
                a.parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id,
                a.last_outcome COLLATE utf8mb4_0900_ai_ci AS last_outcome,
                a.product_id COLLATE utf8mb4_0900_ai_ci AS product_id,
                a.open_model_outcome COLLATE utf8mb4_0900_ai_ci AS open_model_outcome,
                a.open_tools
         FROM (SELECT 1) AS scope
         LEFT JOIN view_agent AS m FORCE INDEX (view_agent_session_fence)
           ON m.product_id = ? AND m.main_session_id = ? AND m.parent_agent_id IS NULL
          AND m.creation_state = 'created'
         LEFT JOIN view_agent AS a
           ON a.session_id = ? AND a.agent_id = ? AND a.product_id = ? AND a.run_id IS NOT NULL
          AND a.creation_state = 'created' AND a.status = 'running'
          AND a.block_inbox_wait = TRUE AND a.blocks IS NOT NULL
         FOR UPDATE OF m, a",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    decode_wait(&row)
}

fn decode_wait(row: &MySqlRow) -> Result<Option<LockedWait>, StoreError> {
    if !row.try_get::<bool, _>("has_agent").map_err(backend)? {
        return Ok(None);
    }
    if !row.try_get::<bool, _>("main_present").map_err(backend)? {
        return Err(StoreError::InconsistentState);
    }
    let session_head = u64::try_from(
        row.try_get::<Option<i64>, _>("session_head").map_err(backend)?.ok_or(StoreError::InconsistentState)?,
    ).map_err(|_| StoreError::InconsistentState)?;
    let state = decode_agent_state(row)?;
    let open = InboxWaitPointers {
        model_seq: row.try_get("open_model_seq").map_err(backend)?,
        outcome: row.try_get("open_model_outcome").map_err(backend)?,
        tools: row.try_get("open_tools").map_err(backend)?,
        step: row.try_get("step").map_err(backend)?,
        through: row.try_get("folded_through").map_err(backend)?,
    }.decode()?;
    let run_id = state.run_id.clone().ok_or(StoreError::InconsistentState)?;
    Ok(Some(LockedWait { state, run_id, open, session_head }))
}
