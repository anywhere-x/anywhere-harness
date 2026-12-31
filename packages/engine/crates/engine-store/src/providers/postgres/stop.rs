use sqlx_core::{query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    LeaseToken, RunCommit, RunCommitRow, RunVersion, StopAgent, StopInitiator, StopOutcome,
    StopPartialOutput, StopStore, StoreError,
    commit::{
        PreparedRunCommit,
        projection::{OpenPointers, plan_commit_with_process_registry},
    },
    journal::checked_fields,
    lease::LEASE_SECONDS,
    stop::{
        ClosedRun, StopDispatchFact, StopRequest, partial::partial_model_rows, unfinished_dispatch_sequences,
    },
    valid_identifier,
};

use super::{
    PostgresProvider,
    admission::{product_query, with_product},
    blocking::{pending_blocks, read_pending},
    commit::write_batch,
    compaction::interrupt_compaction_for_stop,
    database::comparison_now,
    run::{ConfigRead, Target, lock_agent, read_active_run_card, release_valid_lease, signed},
};

impl StopStore for PostgresProvider {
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

impl PostgresProvider {
    async fn submit_stop(
        &self,
        request: StopRequest,
        partial: Option<&StopPartialOutput>,
    ) -> Result<StopOutcome, StoreError> {
        let partial = partial.filter(|output| output.within_budget()).cloned();
        let session_id = request.session_id.clone();
        let masks = self.masks.clone();
        self.write(Some(&session_id), move |connection| {
            Box::pin(async move { stop(connection, request, partial.as_ref(), &masks).await })
        })
        .await
    }
}

const AUTHORIZE_STOP: &str = with_product!(
    " SELECT auth.allowed, COALESCE(a.product_id, (
                 SELECT other.product_id FROM view_agent other WHERE other.session_id = $5
                   AND other.agent_id = $6 AND other.creation_state = 'created' LIMIT 1)),
             EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = $1), a.status, a.run_id
      FROM auth LEFT JOIN view_agent AS a ON auth.allowed AND a.session_id = $5
        AND a.agent_id = $6 AND a.product_id = $1 AND a.creation_state = 'created'"
);

async fn stop(
    connection: &mut PgConnection,
    request: StopRequest,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<StopOutcome, StoreError> {
    // The session transaction is held before taking the product share lock or
    // touching any execution state. An idle claim can still open its next Run.
    let (allowed, owner, archived, status, run_id): (bool, Option<String>, bool, Option<String>, Option<String>) =
        product_query(AUTHORIZE_STOP, &request.product)
            .bind(&request.session_id)
            .bind(&request.agent_id)
            .fetch_one(&mut *connection)
            .await
            .map_err(StoreError::backend)?;
    if !request.needs_close(allowed, owner.as_deref(), archived, status.as_deref(), run_id.as_deref())? {
        return Ok(StopOutcome::Idle);
    }
    let target = Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    };
    let ClosedRun { run_id, version, result_delivery_queued, session_became_idle } =
        close_current_run_with_partial(connection, target, &request.product.id, &request.holder, partial, masks).await?;
    let wake = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM inbox WHERE session_id = $1 AND agent_id = $2
                         AND product_id = $3 AND kind = 'user_message' AND wake)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&request.product.id)
    .fetch_one(connection)
    .await
    .map_err(StoreError::backend)?;
    Ok(StopOutcome::Accepted {
        run_id,
        version,
        wake,
        result_delivery_queued,
        session_became_idle,
    })
}

/// Close the current Run within the caller's authorized session write transaction.
pub(super) async fn close_current_run(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    masks: &crate::store::step_mask::MaskState,
) -> Result<(String, RunVersion), StoreError> {
    let closed = close_current_run_with_partial(connection, target, product_id, holder, None, masks).await?;
    Ok((closed.run_id, closed.version))
}

async fn close_current_run_with_partial(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    close_run(
        connection,
        target,
        product_id,
        holder,
        StopInitiator::User,
        None,
        partial,
        masks,
    )
    .await
}

pub(super) async fn close_delivered_run(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    initiator: StopInitiator,
    source_key: &str,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    close_run(
        connection,
        target,
        product_id,
        holder,
        initiator,
        Some(source_key),
        partial,
        masks,
    )
    .await
}

async fn close_run(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
    initiator: StopInitiator,
    source_key: Option<&str>,
    partial: Option<&StopPartialOutput>,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ClosedRun, StoreError> {
    // The session transaction is already held. Evaluate expiry after locking
    // the previous lease row to account for time spent waiting.
    let previous = if partial.is_some() {
        query_scalar(concat!(
            "WITH locked_lease AS MATERIALIZED (
                 SELECT token, expires_at FROM lease
                 WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 FOR NO KEY UPDATE
             )
             SELECT token FROM locked_lease
             WHERE expires_at > ", comparison_now!(),
        ))
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(product_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(StoreError::backend)?
        .map(LeaseToken)
    } else {
        None
    };
    let token = replace_lease(connection, target, product_id, holder).await?;
    // CF-30: a wired deployment reads the configuration in this same statement
    // (`Always`), so the interrupted `model.call` a stop writes is masked with
    // the configuration of the step it interrupts.
    let config_read = if masks.is_wired() { ConfigRead::Always } else { ConfigRead::Never };
    let mut state = lock_agent(connection, target, &token, config_read).await?;
    let run_id = state.run_id.as_deref().filter(|id| valid_identifier(id))
        .ok_or(StoreError::InconsistentState)?.to_owned();
    read_active_run_card(connection, target, &state, &run_id, false).await?;
    if interrupt_compaction_for_stop(connection, target, &state, &run_id, &token).await? {
        state = lock_agent(connection, target, &token, config_read).await?;
        state.require_active(&run_id)?;
    }
    let open = state.open_pointers()?;
    let now: f64 =
        query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision")
            .fetch_one(&mut *connection)
            .await
            .map_err(StoreError::backend)?;
    let pending = if state.has_pending_blocks {
        read_pending(connection, target, product_id).await?
    } else {
        Vec::new()
    };
    if !pending_blocks(open.as_ref()).eq(pending.iter()) {
        return Err(StoreError::InconsistentState);
    }
    let mut rows = if let Some(open) = &open {
        read_open_step(
            connection, target, product_id, &run_id, state.step, open, initiator, now,
        )
        .await?
    } else if let Some((partial, previous)) = partial.zip(previous.as_ref())
        && partial.run_id == run_id
        && Some(partial.step) == state.step.checked_add(1)
        && let Ok(step) = i64::try_from(partial.step)
    {
        let has_committed_model = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM view_run_step WHERE session_id = $1 AND agent_id = $2
                             AND run_id = $3 AND step = $4 AND type = 'model.call' AND product_id = $6
                             AND seq > $5)",
        )
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(&run_id)
        .bind(step)
        .bind(signed(state.last_step_end_seq.unwrap_or(0))?)
        .bind(product_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
        partial_model_rows(
            Some(partial),
            Some(previous),
            &run_id,
            state.step,
            has_committed_model,
            initiator,
            now,
        )
        .map(Vec::from)
        .unwrap_or_default()
    } else {
        Vec::new()
    };
    let mut ended = initiator.run_ended(&run_id, now);
    if let Some(source_key) = source_key {
        ended.source_key = source_key.to_owned();
    }
    rows.push(ended);
    let batch = PreparedRunCommit::with_block_ends(RunCommit {
        product_id: &state.product_id,
        session_id: target.session_id,
        agent_id: target.agent_id,
        run_id: &run_id,
        lease: &token,
        expected: state.version,
        rows: &rows,
    })?;
    let mut plan = plan_commit_with_process_registry(
        state.version,
        // Same allocation position as a normal commit (S-05): the closing
        // batch is numbered from the session head, never from this subject's
        // own upper bound.
        state.journal_head,
        state.step,
        open,
        state.last_step_end_seq,
        &batch.rows,
        false,
    )?;
    plan.fold_metrics(state.model_metrics.as_deref(), &run_id)?;
    let written = write_batch(connection, target, &run_id, &state, &plan, masks).await?;
    release_valid_lease(connection, target, &token).await?;
    Ok(ClosedRun {
        run_id,
        version: plan.version,
        result_delivery_queued: written.result_delivery_queued,
        session_became_idle: written.session_became_idle,
    })
}

async fn replace_lease(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    holder: &str,
) -> Result<LeaseToken, StoreError> {
    let token: String = query_scalar(
        "INSERT INTO lease (session_id, agent_id, token, holder, expires_at, product_id)
         VALUES ($1, $2, pg_catalog.gen_random_uuid()::text, $3,
                 EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + $4, $5)
         ON CONFLICT (product_id, session_id, agent_id) DO UPDATE SET
            token = EXCLUDED.token, holder = EXCLUDED.holder,
            expires_at = EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + $4
         RETURNING token",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(holder)
    .bind(LEASE_SECONDS as f64)
    .bind(product_id)
    .fetch_one(connection)
    .await
    .map_err(StoreError::backend)?;
    Ok(LeaseToken(token))
}

async fn read_open_step(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    step: u64,
    open: &OpenPointers,
    initiator: StopInitiator,
    now: f64,
) -> Result<Vec<RunCommitRow>, StoreError> {
    let step = signed(step)?;
    let model_seq = signed(open.model_seq)?;
    let pending = open.tools.iter().any(|tool| tool.ended.is_none());
    // Keep the model fact as JSON text. PostgreSQL JSON extraction rejects a
    // recorded U+0000 even when it appears outside the tool declaration.
    let (model, digest, format): (Option<String>, String, i64) = query_as(
        "SELECT CASE WHEN $6 THEN model.content END, model.content_digest, model.format_version
         FROM view_run_step AS model WHERE session_id = $1 AND agent_id = $2 AND run_id = $3
           AND step = $4 AND seq = $5 AND type = 'model.call' AND product_id = $7",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(run_id)
    .bind(step)
    .bind(model_seq)
    .bind(pending)
    .bind(product_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::backend)?
    .ok_or(StoreError::InconsistentState)?;
    let dispatch_sequences = unfinished_dispatch_sequences(open)?;
    let dispatches: Vec<StopDispatchFact> = if dispatch_sequences.is_empty() {
        Vec::new()
    } else {
        query_as::<Postgres, (i64, String, String, i64, f64)>(
            "SELECT seq, content, content_digest, format_version, occurred_at
             FROM view_run_step WHERE session_id = $1 AND agent_id = $2
             AND run_id = $3 AND step = $4 AND seq = ANY($5) AND type = 'tool.dispatched' AND product_id = $6",
        )
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(run_id)
        .bind(step)
        .bind(dispatch_sequences)
        .bind(product_id)
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)?
        .into_iter()
        .map(|(seq, content, digest, format, occurred_at)| {
            let fields = checked_fields(&content, &digest, format)?;
            let call_id = fields.get("call_id")
                .map(|value| serde_json::from_str::<String>(value.get()))
                .transpose().map_err(|_| StoreError::InconsistentState)?;
            Ok((seq, call_id, occurred_at))
        })
        .collect::<Result<_, StoreError>>()?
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
