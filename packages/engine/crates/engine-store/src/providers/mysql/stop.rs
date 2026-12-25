use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    LeaseToken, RunCommit, RunCommitOutcome, RunCommitRow, RunRowKind, RunVersion, StopAgent,
    StopInitiator, StopOutcome, StopPartialOutput, StopStore, StoreError,
    commit::{PreparedRunCommit, projection::OpenPointers},
    journal::checked_fields,
    lease::LEASE_SECONDS,
    stop::{
        ClosedRun, StopDispatchFact, StopRequest, partial::partial_model_rows, unfinished_dispatch_sequences,
    },
    valid_identifier,
};

use super::{
    admission::product_predicate,
    commit::commit_fresh,
    compaction::interrupt_compaction_for_stop,
    database::{MysqlProvider, backend, comparison_now, db_now},
    lease::require_current,
    run::require_active_run_card,
    run_facts::inline_facts,
    run_state::{
        Target, db_time, read_product_agent_state, read_open_pointers, require_active,
        sql_sequence, unsigned,
    },
    wake::find_product_target,
};

impl StopStore for MysqlProvider {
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

impl MysqlProvider {
    async fn submit_stop(
        &self,
        request: StopRequest,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        let partial = partial.filter(|output| output.within_budget());
        self.bounded(async {
            let mut conn = self.begin_locked(&request.session_id).await?;
            let outcome = stop(&mut conn, &request, partial, &self.masks).await?;
            conn.commit().await?;
            Ok(outcome)
        })
        .await
    }
}

const AUTHORIZE_STOP: &str = concat!(
    "SELECT COALESCE(a.product_id, (SELECT other.product_id FROM view_agent other
                WHERE other.session_id = ? AND other.agent_id = ? AND other.creation_state = 'created' LIMIT 1))
                COLLATE utf8mb4_0900_ai_ci,
            EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND product_id = p.id),
            a.status COLLATE utf8mb4_0900_ai_ci, a.run_id COLLATE utf8mb4_0900_ai_ci
     FROM products AS p
     LEFT JOIN view_agent AS a ON a.session_id = ? AND a.agent_id = ? AND a.product_id = p.id AND a.creation_state = 'created'",
    product_predicate!(), " FOR SHARE OF p NOWAIT"
);

async fn stop(
    conn: &mut MySqlConnection,
    request: &StopRequest,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<StopOutcome, StoreError> {
    let product = &request.product;
    let (owner, archived, status, run_id): (Option<String>, bool, Option<String>, Option<String>) =
        query_as(AUTHORIZE_STOP)
            .bind(&request.session_id)
            .bind(&request.agent_id)
            .bind(&request.session_id)
            .bind(&request.session_id)
            .bind(&request.agent_id)
            .bind(&product.id)
            .bind(product.auth_version)
            .bind(product.key_version)
            .bind(product.expires_at)
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend)?
            .ok_or(StoreError::UnverifiedProduct)?;
    if !request.needs_close(true, owner.as_deref(), archived, status.as_deref(), run_id.as_deref())? {
        return Ok(StopOutcome::Idle);
    }
    let target = Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    };
    let ClosedRun { run_id, version, result_delivery_queued, session_became_idle } =
        close_current_run_with_partial(conn, target, &product.id, &request.holder, partial, masks).await?;
    let wake = find_product_target(conn, &product.id, target.session_id, target.agent_id)
        .await?
        .is_some();
    Ok(StopOutcome::Accepted {
        run_id,
        version,
        wake,
        result_delivery_queued,
        session_became_idle,
    })
}

/// Close the active Run in the caller's authorized, unarchived session transaction.
pub(super) async fn close_current_run(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    masks: &crate::store::step_mask::MaskState,
) -> Result<(String, RunVersion), StoreError> {
    let closed = close_current_run_with_partial(conn, target, product_id, holder, None, masks).await?;
    Ok((closed.run_id, closed.version))
}

async fn close_current_run_with_partial(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    close_run(conn, target, product_id, holder, StopInitiator::User, None, partial, masks).await
}

pub(super) async fn close_delivered_run(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    initiator: StopInitiator,
    source_key: &str,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    close_run(conn, target, product_id, holder, initiator, Some(source_key), partial, masks).await
}

async fn close_run(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    initiator: StopInitiator,
    source_key: Option<&str>,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    let (token, previous) = replace_lease(conn, target, product_id, holder, partial.is_some()).await?;
    require_current(conn, target.session_id, target.agent_id, &token).await?;
    let mut state = read_product_agent_state(conn, target, product_id).await?;
    let run_id = state
        .run_id
        .as_deref()
        .filter(|id| valid_identifier(id))
        .ok_or(StoreError::InconsistentState)?
        .to_owned();
    require_active(&state, &run_id)?;
    require_active_run_card(conn, target, &state, &run_id).await?;
    if interrupt_compaction_for_stop(conn, target, &state, &run_id, &token).await? {
        // The interruption advanced the journal in this transaction. Close the
        // same Run from its refreshed, locked position at the shared revision.
        state = read_product_agent_state(conn, target, product_id).await?;
        require_active(&state, &run_id)?;
    }
    let now = db_time(conn).await?;
    let mut rows = if let Some(open) = read_open_pointers(conn, target, &state).await? {
        read_open_step(
            conn, target, product_id, &run_id, state.step, &open, initiator, now,
            state.step_recovery.as_deref(),
        )
        .await?
    } else {
        partial_model_rows(
            partial,
            previous.as_ref(),
            &run_id,
            state.step,
            false,
            initiator,
            now,
        )
        .map_or_else(Vec::new, Vec::from)
    };
    let mut terminal = initiator.run_ended(&run_id, now);
    if let Some(source_key) = source_key {
        terminal.source_key = source_key.to_owned();
    }
    rows.push(terminal);
    let batch = PreparedRunCommit::with_block_ends(RunCommit {
        product_id: &state.product_id,
        session_id: target.session_id,
        agent_id: target.agent_id,
        run_id: &run_id,
        lease: &token,
        expected: state.version,
        rows: &rows,
    })?;
    let RunCommitOutcome::Committed { version, delta, .. } = commit_fresh(conn, target, &batch, masks).await?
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

async fn replace_lease(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    read_previous: bool,
) -> Result<(LeaseToken, Option<LeaseToken>), StoreError> {
    // The session lock guards an absent row. Lock an existing lease before any
    // statement that samples the clock, so a wait cannot age the lease check.
    let (has_previous, token): (bool, String) = query_as(
        "SELECT l.session_id IS NOT NULL,
                CAST(HEX(RANDOM_BYTES(16)) AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci
         FROM (SELECT 1) AS scope LEFT JOIN lease AS l ON l.session_id = ? AND l.agent_id = ? AND l.product_id = ?
         FOR UPDATE OF l NOWAIT",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    let previous = if read_previous && has_previous {
        query_scalar(concat!(
            "SELECT token COLLATE utf8mb4_0900_ai_ci FROM lease
             WHERE session_id = ? AND agent_id = ? AND product_id = ? AND expires_at > ",
            comparison_now!()
        ))
        .bind(target.session_id)
        .bind(target.agent_id)
    .bind(product_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend)?
        .map(LeaseToken)
    } else {
        None
    };
    query(concat!(
        "INSERT INTO lease (session_id, agent_id, product_id, token, holder, expires_at)
         VALUES (?, ?, ?, ?, ?, ",
        db_now!(),
        " + ?) AS replacement
         ON DUPLICATE KEY UPDATE token = replacement.token, holder = replacement.holder,
                                 expires_at = replacement.expires_at"
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .bind(&token)
    .bind(holder)
    .bind(LEASE_SECONDS)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok((LeaseToken(token), previous))
}

async fn read_open_step(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    step: u64,
    open: &OpenPointers,
    initiator: StopInitiator,
    now: f64,
    step_recovery: Option<&str>,
) -> Result<Vec<RunCommitRow>, StoreError> {
    let pending = open.tools.iter().any(|tool| tool.ended.is_none());
    let blocks = super::blocking::read_product_pending(conn, target, product_id).await?;
    if !super::blocking::pending_blocks(Some(open)).eq(&blocks) {
        return Err(StoreError::InconsistentState);
    }
    let dispatch_sequences = unfinished_dispatch_sequences(open)?;
    if let Some(encoded) = step_recovery {
        let facts = inline_facts(encoded, run_id)?;
        let read_fact = |seq, kind: RunRowKind| {
            facts.iter()
                .find(|fact| fact.seq == seq && fact.step == Some(step) && fact.kind == kind.name())
                .ok_or(StoreError::InconsistentState)
        };
        let model = read_fact(open.model_seq, RunRowKind::ModelCall)?;
        let dispatches = dispatch_sequences
            .into_iter()
            .map(|seq| {
                let fact = read_fact(unsigned(seq)?, RunRowKind::ToolDispatched)?;
                let fields = checked_fields(&fact.content, &fact.digest, fact.format)?;
                let call_id = fields
                    .get("call_id")
                    .map(|value| serde_json::from_str::<String>(value.get()))
                    .transpose()
                    .map_err(|_| StoreError::InconsistentState)?;
                Ok((seq, call_id, fact.occurred_at))
            })
            .collect::<Result<Vec<StopDispatchFact>, StoreError>>()?;
        let model = pending.then_some((model.content.as_str(), model.digest.as_str(), model.format));
        return initiator.close_step(run_id, open, model, dispatches, now);
    }

    let step = sql_sequence(step)?;
    let model_seq = sql_sequence(open.model_seq)?;
    let (model, digest, format): (Option<String>, String, i64) = query_as(
        "SELECT CASE WHEN ? THEN content END, content_digest, format_version
         FROM view_run_step WHERE session_id = ? AND agent_id = ? AND run_id = ?
           AND step = ? AND seq = ? AND type = 'model.call' AND product_id = ?",
    ).bind(pending).bind(target.session_id).bind(target.agent_id).bind(run_id).bind(step).bind(model_seq).bind(product_id)
        .fetch_optional(&mut *conn).await.map_err(backend)?.ok_or(StoreError::InconsistentState)?;
    let dispatches = if dispatch_sequences.is_empty() {
        Vec::new()
    } else {
        let sequences = serde_json::to_string(&dispatch_sequences)
            .map_err(|_| StoreError::InconsistentState)?;
        query_as::<_, StopDispatchFact>(
            "SELECT dispatch.seq,
                    JSON_UNQUOTE(JSON_EXTRACT(dispatch.content, '$.call_id')) COLLATE utf8mb4_0900_ai_ci,
                    dispatch.occurred_at
             FROM JSON_TABLE(?, '$[*]' COLUMNS (seq BIGINT PATH '$' ERROR ON ERROR)) AS pointers
             STRAIGHT_JOIN view_run_step AS dispatch
               ON dispatch.product_id = ? AND dispatch.session_id = ? AND dispatch.agent_id = ?
              AND dispatch.seq = pointers.seq AND dispatch.run_id = ? AND dispatch.step = ?
              AND dispatch.type = 'tool.dispatched'",
        ).bind(sequences).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(run_id).bind(step)
            .fetch_all(conn).await.map_err(backend)?
    };
    initiator.close_step(
        run_id,
        open,
        model
            .as_deref()
            .map(|content| (content, digest.as_str(), format)),
        dispatches,
        now,
    )
}
