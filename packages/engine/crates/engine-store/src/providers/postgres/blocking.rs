//! PostgreSQL authority for pending approvals and waits.

use crate::store::blocking::projection::decode_pending;

use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_postgres::PgConnection;

use crate::store::{
    ApprovalAnswer, BlockEnd, BlockInvalidArgument, BlockPatrolCursor, BlockPatrolKind,
    BlockPatrolPage, BlockResolution, BlockRun, BlockTarget, BlockingStore, InboxWaitStatus,
    RunVersion, RunWriteGuard, SessionBlockAnswer, SessionBlockResolution,
    SessionBlockTarget, StoreError, SuspendOutcome, WaitAnswer,
    admission::VerifiedProduct,
    blocking::{
        facts::start_key,
        projection::{PendingBlock, PendingKind, closed_block_kind},
        valid_block_id,
    },
    commit::{
        PreparedRow,
        projection::{ApprovalModel, CommitPlan, OpenPointers, plan_commit_with_process_registry},
    },
    valid_identifier,
};

use super::{
    PostgresProvider,
    admission::{product_query, with_product},
    commit::write_batch,
    database::comparison_now,
    run::{
        AgentState, ConfigRead, Target, agent_state, lock_agent, release_valid_lease,
        require_valid_lease, signed,
    },
    wake::read_product_wake_target,
};

mod ai_review;
mod approval_config;
mod inbox;
mod patrol;

impl PostgresProvider {
    async fn read_inbox_status(&self, run: BlockRun<'_>, for_yield: bool) -> Result<InboxWaitStatus, StoreError> {
        if ![run.session_id, run.agent_id, run.run_id]
            .into_iter()
            .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let (session, agent, run_id, lease) = (
            run.session_id.to_owned(),
            run.agent_id.to_owned(),
            run.run_id.to_owned(),
            run.lease.clone(),
        );
        self.read(move |connection| {
            Box::pin(async move {
                inbox::status(
                    connection,
                    BlockRun {
                        session_id: &session,
                        agent_id: &agent,
                        run_id: &run_id,
                        lease: &lease,
                    },
                    for_yield,
                )
                .await
            })
        })
        .await
    }
}

impl BlockingStore for PostgresProvider {
    async fn respond_to_session_block(
        &self,
        target: SessionBlockTarget<'_>,
        answer: SessionBlockAnswer,
    ) -> Result<SessionBlockResolution, StoreError> {
        if !valid_identifier(target.session_id) || !valid_block_id(target.block_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let product = target.product.verify_shape()?;
        let update = target.pending_update()?;
        let session = target.session_id.to_owned();
        let block_id = target.block_id.to_owned();
        self.write(Some(target.session_id), move |connection| Box::pin(async move {
            let (authorized, main, archived): (bool, Option<String>, bool) = product_query(with_product!(
                " SELECT auth.allowed, a.agent_id,
                         EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = $1)
                  FROM auth LEFT JOIN view_agent a ON auth.allowed AND a.product_id = $1
                    AND a.session_id = $5 AND a.parent_agent_id IS NULL AND a.creation_state = 'created'"
            ), &product).bind(&session).fetch_one(&mut *connection).await.map_err(StoreError::backend)?;
            if !authorized {
                return Err(StoreError::UnverifiedProduct);
            }
            if archived || main.is_none() {
                return Err(StoreError::AgentNotFound);
            }
            let agent: Option<String> = query_scalar(
                "SELECT a.agent_id FROM view_agent a
                 WHERE a.product_id = $1 AND a.session_id = $2 AND a.creation_state = 'created'
                   AND a.status = 'running' AND a.blocks IS NOT NULL
                   AND EXISTS (SELECT 1 FROM json_array_elements(a.blocks::json) b WHERE b->>'block_id' = $3)",
            ).bind(&product.id).bind(&session).bind(&block_id)
                .fetch_optional(&mut *connection).await.map_err(StoreError::backend)?;
            let Some(agent_id) = agent else { return Ok(SessionBlockResolution::NotFound) };
            if update.is_some() && main.as_ref() != Some(&agent_id) {
                return Ok(SessionBlockResolution::InvalidArgument(BlockInvalidArgument::NotMain));
            }
            let scope = Target { session_id: &session, agent_id: &agent_id };
            let agent = lock_blocked_agent(connection, scope, &product.id).await?
                .ok_or(StoreError::InconsistentState)?;
            let block = agent.pending.iter().find(|block| block.block_id == block_id)
                .ok_or(StoreError::InconsistentState)?;
            let end = match answer.into_end(block.kind) {
                Ok(end) => end,
                Err(reason) => return Ok(SessionBlockResolution::InvalidArgument(reason)),
            };
            let (version, wake) = end_pending(connection, scope, &agent.state, block, &end).await?;
            let version = if let Some(update) = update {
                let (_, admission) = super::admission::submit_pending(connection, update).await?;
                version.with_block_update(admission)?
            } else { version };
            Ok(SessionBlockResolution::Recorded { agent_id, version, wake })
        })).await
    }

    async fn approval_config(
        &self,
        scope: crate::store::ApprovalConfigScope<'_>,
    ) -> Result<crate::store::ApprovalConfig, StoreError> {
        self.read_approval_config(scope).await
    }

    async fn inbox_wait_status(&self, run: BlockRun<'_>) -> Result<InboxWaitStatus, StoreError> {
        self.read_inbox_status(run, false).await
    }

    async fn has_inbox_yield_input(&self, run: BlockRun<'_>) -> Result<bool, StoreError> {
        Ok(self.read_inbox_status(run, true).await? == InboxWaitStatus::Ready)
    }

    async fn approve(
        &self,
        target: BlockTarget<'_>,
        answer: ApprovalAnswer,
    ) -> Result<BlockResolution, StoreError> {
        resolve(self, target, ProductAnswer::Approval(answer)).await
    }

    async fn resolve(
        &self,
        target: BlockTarget<'_>,
        answer: WaitAnswer,
    ) -> Result<BlockResolution, StoreError> {
        resolve(self, target, ProductAnswer::Wait(answer)).await
    }

    async fn resolve_inbox_wait(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<crate::store::BlockPatrolChange>, StoreError> {
        if ![product_id, session_id, agent_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        inbox::resolve(self, product_id, session_id, agent_id).await
    }

    /// N-04: the bare database clock, with no test offset. The caller forms
    /// an engine-owned absolute *deadline* from it (a written fact), which
    /// N-04 places on the same timeline as every other written fact; the
    /// offset belongs only to the comparison side (`comparison_clock`, used
    /// by the expiry patrol). The two are the same clock in a production
    /// build; the `database-contract-tests` fixture shifts only this one
    /// view, which is what lets a test advance time for the patrol while the
    /// end fact stays on the database clock. Switching this read to the
    /// comparison clock would move deadlines onto the shifted axis and break
    /// that contract.
    async fn block_clock(&self) -> Result<f64, StoreError> {
        self.read(|connection| Box::pin(db_clock(connection))).await
    }

    async fn suspend_run_guarded(
        &self,
        run: BlockRun<'_>,
        guard: RunWriteGuard,
    ) -> Result<SuspendOutcome, StoreError> {
        if ![run.session_id, run.agent_id, run.run_id]
            .into_iter()
            .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let (session_id, agent_id, run_id, lease) = (
            run.session_id.to_owned(),
            run.agent_id.to_owned(),
            run.run_id.to_owned(),
            run.lease.clone(),
        );
        self.write(Some(run.session_id), move |connection| {
            Box::pin(async move {
                let target = Target {
                    session_id: &session_id,
                    agent_id: &agent_id,
                };
                let state = lock_agent(connection, target, &lease, ConfigRead::Never).await?;
                state.require_active(&run_id)?;
                if state.open_model_seq.is_none() {
                    return Err(StoreError::RequestConflict);
                }
                if state.has_pending_blocks {
                    guard.check()?;
                    release_valid_lease(connection, target, &lease).await?;
                    Ok(SuspendOutcome::Parked)
                } else {
                    require_valid_lease(connection, target, &lease).await?;
                    guard.check()?;
                    Ok(SuspendOutcome::WakeInline(state.version))
                }
            })
        })
        .await
    }

    async fn patrol_block_head(
        &self,
        limit: usize,
    ) -> Result<(BlockPatrolKind, BlockPatrolPage), StoreError> {
        patrol::head(self, limit).await
    }

    async fn patrol_blocks(
        &self,
        kind: BlockPatrolKind,
        limit: usize,
        after: Option<&BlockPatrolCursor>,
    ) -> Result<BlockPatrolPage, StoreError> {
        patrol::run(self, kind, limit, after).await
    }
}

enum ProductAnswer {
    Approval(ApprovalAnswer),
    Wait(WaitAnswer),
}

impl ProductAnswer {
    fn into_end(self, kind: PendingKind) -> Result<BlockEnd, BlockInvalidArgument> {
        match self {
            Self::Approval(answer) => kind.approve(answer),
            Self::Wait(answer) => kind.resolve(answer),
        }
    }
}

async fn resolve(
    store: &PostgresProvider,
    target: BlockTarget<'_>,
    answer: ProductAnswer,
) -> Result<BlockResolution, StoreError> {
    if ![target.session_id, target.agent_id]
        .into_iter()
        .all(valid_identifier)
        || !valid_block_id(target.block_id)
    {
        return Err(StoreError::InvalidIdentity);
    }
    let product = target.product.verify_shape()?;
    let (session_id, agent_id, block_id) = (
        target.session_id.to_owned(),
        target.agent_id.to_owned(),
        target.block_id.to_owned(),
    );
    store
        .write(Some(target.session_id), move |connection| {
            Box::pin(async move {
                let target = Target {
                    session_id: &session_id,
                    agent_id: &agent_id,
                };
                authorize_product(connection, target, &product).await?;
                if let Some(agent) = lock_blocked_agent(connection, target, &product.id).await?
                    && let Some(block) = agent
                        .pending
                        .iter()
                        .find(|block| block.block_id == block_id)
                {
                    let end = match answer.into_end(block.kind) {
                        Ok(end) => end,
                        Err(error) => return Ok(BlockResolution::InvalidArgument(error)),
                    };
                    let (version, wake) =
                        end_pending(connection, target, &agent.state, block, &end).await?;
                    return Ok(BlockResolution::Resolved { version, wake });
                }
                let Some(kind) = ended_kind(connection, target, &product.id, &block_id).await? else {
                    return Ok(BlockResolution::NotFound);
                };
                Ok(match answer.into_end(kind) {
                    Ok(_) => BlockResolution::AlreadyResolved,
                    Err(error) => BlockResolution::InvalidArgument(error),
                })
            })
        })
        .await
}

const AUTHORIZE: &str = with_product!(
    " SELECT auth.allowed, COALESCE(a.product_id, (
                 SELECT other.product_id FROM view_agent other WHERE other.session_id = $5
                   AND other.agent_id = $6 AND other.creation_state = 'created' LIMIT 1)),
             EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = $1)
      FROM auth LEFT JOIN view_agent AS a ON auth.allowed AND a.session_id = $5
          AND a.agent_id = $6 AND a.product_id = $1 AND a.creation_state = 'created'"
);

async fn authorize_product(
    connection: &mut PgConnection,
    target: Target<'_>,
    product: &VerifiedProduct,
) -> Result<(), StoreError> {
    let (allowed, owner, archived): (bool, Option<String>, bool) =
        product_query(AUTHORIZE, product)
            .bind(target.session_id)
            .bind(target.agent_id)
            .fetch_one(connection)
            .await
            .map_err(StoreError::backend)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    if owner.as_deref().ok_or(StoreError::AgentNotFound)? != product.id {
        return Err(StoreError::Forbidden);
    }
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

struct BlockedAgent {
    product_id: String,
    state: AgentState,
    pending: Vec<PendingBlock>,
}

/// The session transaction serializes the block writer with lease operations.
/// Free resolution locks the current view without acquiring a worker lease.
async fn lock_blocked_agent(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Option<BlockedAgent>, StoreError> {
    query(
        "SELECT product_id, status, run_id, step, rev, folded_through, config_seq,
                open_model_seq, open_model_outcome, open_tools, last_step_end_seq, environment_notice_step,
                context_used, model_metrics, blocks, TRUE AS has_pending_blocks, parent_agent_id, last_outcome,
                NULL::text AS config, NULL::text AS last_model_transport,
                COALESCE((SELECT main.journal_head FROM view_agent AS main
                           WHERE main.session_id = view_agent.session_id
                             AND main.product_id = view_agent.product_id
                             AND main.parent_agent_id IS NULL AND main.creation_state = 'created'), 0) AS journal_head
         FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3
           AND creation_state = 'created' AND status = 'running' AND blocks IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1 AND product_id = $3)
         FOR NO KEY UPDATE",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_optional(connection)
    .await
    .map_err(StoreError::backend)?
    .map(|row| {
        let blocks = row
            .try_get::<&str, _>("blocks")
            .map_err(StoreError::backend)?;
        Ok(BlockedAgent {
            product_id: row.try_get("product_id").map_err(StoreError::backend)?,
            state: agent_state(&row)?,
            pending: decode_pending(Some(blocks))?,
        })
    })
    .transpose()
}

pub(super) fn pending_blocks<'a>(
    open: Option<&'a OpenPointers>,
) -> impl Iterator<Item = &'a PendingBlock> {
    open.into_iter()
        .flat_map(|open| &open.tools)
        .filter_map(|tool| {
            tool.block
                .as_ref()
                .filter(|pointer| pointer.ended.is_none())
        })
        .map(|pointer| &pointer.block)
}

#[derive(Default)]
pub(super) struct BlockColumns {
    pub(super) blocks: Option<String>,
    pub(super) deadline: Option<f64>,
    pub(super) inbox_wait: Option<bool>,
}

pub(super) fn block_columns(open: Option<&OpenPointers>) -> Result<BlockColumns, StoreError> {
    let blocks: Vec<_> = pending_blocks(open).collect();
    Ok(BlockColumns {
        deadline: blocks
            .iter()
            .filter_map(|block| block.deadline)
            .reduce(f64::min),
        inbox_wait: blocks
            .iter()
            .any(|block| block.kind == PendingKind::InboxWait)
            .then_some(true),
        blocks: (!blocks.is_empty())
            .then(|| serde_json::to_string(&blocks))
            .transpose()
            .map_err(|_| StoreError::InconsistentState)?,
    })
}

pub(super) async fn read_pending(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Vec<PendingBlock>, StoreError> {
    let blocks: Option<String> =
        query_scalar("SELECT blocks FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3")
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .fetch_one(connection)
            .await
            .map_err(StoreError::backend)?;
    decode_pending(blocks.as_deref())
}


async fn ended_kind(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    block_id: &str,
) -> Result<Option<PendingKind>, StoreError> {
    let row: Option<(String, Option<String>, Option<String>)> = query_as(
        "SELECT s.kind, s.block_kind, e.kind
         FROM run_source_identity AS s LEFT JOIN run_source_identity AS e
           ON e.product_id = s.product_id AND e.session_id = s.session_id AND e.agent_id = s.agent_id
              AND e.source_key = $4 AND e.run_id = s.run_id AND e.step = s.step
              AND e.block_call_id = s.block_call_id AND e.seq > s.seq
         WHERE s.session_id = $1 AND s.agent_id = $2 AND s.source_key = $3 AND s.product_id = $5
           AND s.kind IN ('approval.started', 'wait.started')",
    )
    .bind(target.session_id).bind(target.agent_id).bind(start_key(block_id)).bind(block_id).bind(product_id)
    .fetch_optional(connection).await.map_err(StoreError::backend)?;

    row.map(|(start, kind, end)| closed_block_kind(&start, kind.as_deref(), end.as_deref())).transpose()
}

async fn end_pending(
    connection: &mut PgConnection,
    target: Target<'_>,
    state: &AgentState,
    block: &PendingBlock,
    end: &BlockEnd,
) -> Result<(RunVersion, bool), StoreError> {
    let run_id = state
        .run_id
        .as_deref()
        .ok_or(StoreError::InconsistentState)?;
    state.require_active(run_id)?;
    let open = state.open_pointers()?;
    if !pending_blocks(open.as_ref()).any(|current| current == block) {
        return Err(StoreError::InconsistentState);
    }
    let rows = [PreparedRow::try_from(
        &end.row(&block.block_id, &block.call_id),
    )?];
    let plan = plan_commit_with_process_registry(
        state.version,
        // Same allocation position as a normal commit (S-05): the block
        // resolution is numbered from the session head, never from this
        // subject's own upper bound.
        state.journal_head,
        state.step,
        open,
        state.last_step_end_seq,
        &rows,
        false,
    )?;
    // A block's end row merges a verdict into a card whose call triple was
    // masked when the block started; it writes no new model-output text.
    write_batch(connection, target, run_id, state, &plan, &Default::default()).await?;
    let wake = read_product_wake_target(connection, &state.product_id, target.session_id, target.agent_id)
        .await?
        .is_some();
    Ok((plan.version, wake))
}

pub(super) async fn validate_approval_names(
    connection: &mut PgConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    plan: &CommitPlan<'_>,
) -> Result<(), StoreError> {
    match plan.approval_model(state.open_model_seq)? {
        None => Ok(()),
        Some(ApprovalModel::InBatch(model)) => plan.validate_approval_names(model),
        Some(ApprovalModel::Committed(seq)) => {
            let (content, digest, format): (String, String, i64) = query_as(
                "SELECT content, content_digest, format_version FROM view_run_step
                 WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND seq = $4
                   AND run_id = $5 AND step = $6 AND type = 'model.call'",
            )
            .bind(&state.product_id).bind(target.session_id).bind(target.agent_id)
            .bind(signed(seq)?).bind(run_id).bind(signed(plan.step)?)
            .fetch_optional(connection).await.map_err(StoreError::backend)?
            .ok_or(StoreError::InconsistentState)?;
            plan.validate_approval_names(&ApprovalModel::decode(&content, &digest, format)?)
        }
    }
}

async fn db_clock(connection: &mut PgConnection) -> Result<f64, StoreError> {
    query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision")
        .fetch_one(connection)
        .await
        .map_err(StoreError::backend)
}

async fn comparison_clock(connection: &mut PgConnection) -> Result<f64, StoreError> {
    query_scalar(concat!("SELECT ", comparison_now!()))
        .fetch_one(connection)
        .await
        .map_err(StoreError::backend)
}
