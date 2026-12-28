//! MySQL authority for parked Runs and their product or patrol resolutions.

pub(super) use crate::store::blocking::projection::decode_pending;

use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    ApprovalAnswer, BlockEnd, BlockInvalidArgument, BlockPatrolChange, BlockPatrolCursor,
    BlockPatrolKind, BlockPatrolPage, BlockResolution, BlockRun, BlockTarget, BlockingStore,
    InboxWaitStatus, RunCommitOutcome, RunRowKind, RunVersion, RunWriteGuard, StoreError,
    SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget, SuspendOutcome, WaitAnswer,
    admission::VerifiedProduct,
    blocking::{
        facts::start_key,
        projection::{PendingBlock, PendingKind, closed_block_kind},
        valid_block_id,
    },
    commit::{PreparedRow, projection::{ApprovalModel, CommitPlan, OpenPointers}},
    valid_identifier,
};

use super::{
    admission::product_predicate,
    commit::write_facts,
    database::{MysqlProvider, WriteStage, backend, comparison_now, db_now},
    internal_inbox::require_product_unarchived,
    lease::{current_lease_product, lock_matching, release_current, require_current},
    replay::begin_read_snapshot,
    run_facts::{inline_facts, journal_source_matches},
    run_state::{
        Target, agent_state_columns, db_time, decode_agent_state, read_product_agent_state, require_active,
        sql_sequence,
    },
    wake::find_product_target,
};

mod ai_review;
mod approval_config;
mod observe_inbox;

const MAX_BLOCK_PATROL: usize = 32;

impl MysqlProvider {
    async fn read_inbox_status(&self, run: BlockRun<'_>, for_yield: bool) -> Result<InboxWaitStatus, StoreError> {
        if ![run.session_id, run.agent_id, run.run_id]
            .into_iter()
            .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let target = Target { session_id: run.session_id, agent_id: run.agent_id };
        let result = self.bounded(async {
            let mut conn = self.checkout().await?;
            let result = read_inbox_status(&mut conn, target, run.run_id, run.lease, for_yield).await;
            if result.is_ok() {
                conn.finish_autocommit_read().await?;
            }
            result
        }).await;
        WriteStage::BeforeCommit.classify(result)
    }
}

impl BlockingStore for MysqlProvider {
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
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(target.session_id).await?;
            let main: Option<String> = query_scalar(concat!(
                "SELECT a.agent_id COLLATE utf8mb4_0900_ai_ci FROM products p
                 LEFT JOIN view_agent a ON a.product_id = p.id AND a.session_id = ?
                    AND a.parent_agent_id IS NULL AND a.creation_state = 'created'
                    AND NOT EXISTS (SELECT 1 FROM archive_block b
                        WHERE b.product_id = a.product_id AND b.session_id = a.session_id)",
                product_predicate!(), " FOR SHARE OF p NOWAIT"
            )).bind(target.session_id).bind(&product.id).bind(product.auth_version)
                .bind(product.key_version).bind(product.expires_at)
                .fetch_optional(&mut *conn).await.map_err(backend)?
                .ok_or(StoreError::UnverifiedProduct)?;
            if main.is_none() {
                return Err(StoreError::AgentNotFound);
            }
            let agent: Option<String> = query_scalar(
                "SELECT a.agent_id COLLATE utf8mb4_0900_ai_ci FROM view_agent a
                 WHERE a.product_id = ? AND a.session_id = ? AND a.creation_state = 'created'
                   AND a.status = 'running' AND a.blocks IS NOT NULL
                   AND EXISTS (SELECT 1 FROM JSON_TABLE(a.blocks, '$[*]' COLUMNS (
                         block_id VARCHAR(255) PATH '$.block_id' ERROR ON ERROR
                       )) AS b WHERE CAST(b.block_id AS BINARY) = CAST(? AS BINARY))",
            ).bind(&product.id).bind(target.session_id).bind(target.block_id)
                .fetch_optional(&mut *conn).await.map_err(backend)?;
            let Some(agent_id) = agent else {
                stage.commit(conn, false).await?;
                return Ok(SessionBlockResolution::NotFound);
            };
            if update.is_some() && main.as_ref() != Some(&agent_id) {
                return Ok(SessionBlockResolution::InvalidArgument(BlockInvalidArgument::NotMain));
            }
            let scope = Target { session_id: target.session_id, agent_id: &agent_id };
            let block = read_product_pending(&mut conn, scope, &product.id).await?
                .into_iter().find(|block| block.block_id == target.block_id)
                .ok_or(StoreError::InconsistentState)?;
            let end = match answer.into_end(block.kind) {
                Ok(end) => end,
                Err(reason) => {
                    stage.commit(conn, false).await?;
                    return Ok(SessionBlockResolution::InvalidArgument(reason));
                }
            };
            let (version, wake) = end_pending(&mut conn, scope, &product.id, &block, &end).await?;
            let version = if let Some(update) = update {
                let (_, admission) = super::admission::submit_pending(&mut conn, update).await?;
                version.with_block_update(admission)?
            } else { version };
            stage.commit(conn, true).await?;
            Ok(SessionBlockResolution::Recorded { agent_id, version, wake })
        }).await;
        stage.classify(result)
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
        resolve_product(self, target, ProductAnswer::Approval(answer)).await
    }

    async fn resolve(
        &self,
        target: BlockTarget<'_>,
        answer: WaitAnswer,
    ) -> Result<BlockResolution, StoreError> {
        resolve_product(self, target, ProductAnswer::Wait(answer)).await
    }

    async fn resolve_inbox_wait(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<BlockPatrolChange>, StoreError> {
        if ![product_id, session_id, agent_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        observe_inbox::resolve(self, product_id, Target { session_id, agent_id }).await
    }

    /// N-04: the bare database clock (`db_now!`, no test offset). The caller
    /// forms an engine-owned absolute *deadline* from it (a written fact),
    /// which N-04 places on the same timeline as every other written fact;
    /// the offset belongs only to the comparison side (`comparison_clock`,
    /// used by the expiry patrol). The two are the same clock in a production
    /// build; the `database-contract-tests` fixture shifts only this one
    /// view, which is what lets a test advance time for the patrol while the
    /// end fact stays on the database clock. Switching this read to the
    /// comparison clock would move deadlines onto the shifted axis and break
    /// that contract.
    async fn block_clock(&self) -> Result<f64, StoreError> {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let now = db_time(&mut conn).await?;
            conn.finish_autocommit_read().await?;
            Ok(now)
        })
        .await
    }

    async fn suspend_run_guarded(
        &self,
        run: BlockRun<'_>,
        guard: RunWriteGuard,
    ) -> Result<SuspendOutcome, StoreError> {
        if ![run.session_id, run.agent_id, run.run_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let target = Target { session_id: run.session_id, agent_id: run.agent_id };
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(target.session_id).await?;
            if !lock_matching(&mut conn, target.session_id, target.agent_id, run.lease).await? {
                return Err(StoreError::LeaseDenied);
            }
            let product_id =
                current_lease_product(&mut conn, target.session_id, target.agent_id, run.lease).await?;
            require_product_unarchived(&mut conn, &product_id, target.session_id).await?;
            let state = read_product_agent_state(&mut conn, target, &product_id).await?;
            require_active(&state, run.run_id)?;
            if state.open_model_seq.is_none() {
                return Err(StoreError::RequestConflict);
            }
            let pending = has_pending(&mut conn, target, &product_id).await?;
            guard.check()?;
            let outcome = if pending {
                release_current(&mut conn, target.session_id, target.agent_id, run.lease).await?;
                SuspendOutcome::Parked
            } else {
                require_current(&mut conn, target.session_id, target.agent_id, run.lease).await?;
                SuspendOutcome::WakeInline(state.version)
            };
            stage.commit(conn, pending).await?;
            Ok(outcome)
        }).await;
        stage.classify(result)
    }

    async fn patrol_blocks(
        &self,
        kind: BlockPatrolKind,
        limit: usize,
        after: Option<&BlockPatrolCursor>,
    ) -> Result<BlockPatrolPage, StoreError> {
        if limit == 0 {
            return Ok(BlockPatrolPage::default());
        }
        let limit = limit.min(MAX_BLOCK_PATROL);
        validate_cursor(kind, after)?;
        let candidates = self.bounded(async {
            let mut conn = self.checkout().await?;
            let result = candidates(&mut conn, kind, limit as u32, after).await?;
            conn.finish_autocommit_read().await?;
            Ok(result)
        }).await;
        let candidates = WriteStage::BeforeCommit.classify(candidates)?;
        let next = (candidates.len() == limit)
            .then(|| candidates.last().expect("full nonempty page").cursor.clone());
        let mut page = BlockPatrolPage { changes: Vec::new(), next };
        for candidate in candidates {
            let target = Target {
                session_id: &candidate.cursor.session_id,
                agent_id: &candidate.cursor.agent_id,
            };
            if kind == BlockPatrolKind::Inbox {
                if candidate.has_input {
                    page.record(kind, observe_inbox::resolve(self, &candidate.product_id, target).await);
                }
                continue;
            }
            let mut stage = WriteStage::default();
            let result = self.bounded(async {
                let mut conn = self.begin_locked(target.session_id).await?;
                let change = expire_candidate(&mut conn, target, &candidate.product_id).await?;
                stage.commit(conn, change.is_some()).await?;
                Ok(change)
            }).await;
            page.record(kind, stage.classify(result));
        }
        Ok(page)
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

async fn resolve_product(
    provider: &MysqlProvider,
    scope: BlockTarget<'_>,
    answer: ProductAnswer,
) -> Result<BlockResolution, StoreError> {
    if ![scope.session_id, scope.agent_id].into_iter().all(valid_identifier)
        || !valid_block_id(scope.block_id)
    {
        return Err(StoreError::InvalidIdentity);
    }
    let product = scope.product.verify_shape()?;
    let target = Target { session_id: scope.session_id, agent_id: scope.agent_id };
    let mut stage = WriteStage::default();
    let result = provider.bounded(async {
        let mut conn = provider.begin_locked(target.session_id).await?;
        authorize_product(&mut conn, target, &product).await?;
        let resolved = resolve_locked(&mut conn, target, &product.id, scope.block_id, answer).await?;
        stage.commit(conn, matches!(resolved, BlockResolution::Resolved { .. })).await?;
        Ok(resolved)
    }).await;
    stage.classify(result)
}

async fn authorize_product(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product: &VerifiedProduct,
) -> Result<(), StoreError> {
    // NOWAIT keeps the database clock check fresh even if a product or a child
    // agent row is locked outside the named session lock.
    let (owner, archived): (Option<String>, bool) = query_as(concat!(
        "SELECT COALESCE(a.product_id, (SELECT other.product_id FROM view_agent other
                    WHERE other.session_id = a_key.session_id AND other.agent_id = a_key.agent_id
                      AND other.creation_state = 'created' LIMIT 1)) COLLATE utf8mb4_0900_ai_ci,
                EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND product_id = p.id)
         FROM products AS p CROSS JOIN (SELECT ? AS session_id, ? AS agent_id) a_key
         LEFT JOIN view_agent AS a
           ON a.session_id = a_key.session_id AND a.agent_id = a_key.agent_id
             AND a.product_id = p.id AND a.creation_state = 'created'",
        product_predicate!(), " FOR SHARE OF p NOWAIT FOR UPDATE OF a NOWAIT"
    ))
    .bind(target.session_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&product.id)
    .bind(product.auth_version)
    .bind(product.key_version)
    .bind(product.expires_at)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    if owner.as_deref().ok_or(StoreError::AgentNotFound)? != product.id {
        return Err(StoreError::Forbidden);
    }
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

async fn resolve_locked(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    block_id: &str,
    answer: ProductAnswer,
) -> Result<BlockResolution, StoreError> {
    if let Some(block) = read_product_pending(conn, target, product_id).await?.into_iter().find(|block| block.block_id == block_id) {
        let end = match answer.into_end(block.kind) {
            Ok(end) => end,
            Err(error) => return Ok(BlockResolution::InvalidArgument(error)),
        };
        let (version, wake) = end_pending(conn, target, product_id, &block, &end).await?;
        return Ok(BlockResolution::Resolved { version, wake });
    }
    let Some(kind) = ended_kind(conn, target, product_id, block_id).await? else {
        return Ok(BlockResolution::NotFound);
    };
    Ok(match answer.into_end(kind) {
        Ok(_) => BlockResolution::AlreadyResolved,
        Err(error) => BlockResolution::InvalidArgument(error),
    })
}

pub(super) fn pending_blocks(open: Option<&OpenPointers>) -> impl Iterator<Item = &PendingBlock> {
    open.into_iter()
        .flat_map(|open| &open.tools)
        .filter_map(|tool| tool.block.as_ref().filter(|block| block.ended.is_none()))
        .map(|block| &block.block)
}

pub(super) struct PendingColumns {
    pub(super) blocks: Option<String>,
    pub(super) deadline: Option<f64>,
    pub(super) inbox_wait: Option<bool>,
}

pub(super) fn pending_columns(open: Option<&OpenPointers>) -> Result<PendingColumns, StoreError> {
    let blocks: Vec<_> = pending_blocks(open).collect();
    let deadline = blocks.iter().filter_map(|block| block.deadline).reduce(f64::min);
    let inbox_wait = blocks.iter().any(|block| block.kind == PendingKind::InboxWait).then_some(true);
    let blocks = (!blocks.is_empty()).then(|| serde_json::to_string(&blocks)).transpose()
        .map_err(|_| StoreError::InconsistentState)?;
    Ok(PendingColumns { blocks, deadline, inbox_wait })
}


pub(super) async fn read_product_pending(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Vec<PendingBlock>, StoreError> {
    let raw: Option<String> = query_scalar(
        "SELECT blocks FROM view_agent WHERE session_id = ? AND agent_id = ? AND product_id = ?",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    decode_pending(raw.as_deref())
}

async fn has_pending(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<bool, StoreError> {
    query_scalar("SELECT blocks IS NOT NULL FROM view_agent
                  WHERE product_id = ? AND session_id = ? AND agent_id = ?")
        .bind(product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .fetch_one(conn)
        .await
        .map_err(backend)
}

pub(super) async fn validate_approval_names(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    open_model_seq: Option<u64>,
    plan: &CommitPlan<'_>,
    step_recovery: Option<&str>,
) -> Result<(), StoreError> {
    match plan.approval_model(open_model_seq)? {
        None => Ok(()),
        Some(ApprovalModel::InBatch(model)) => plan.validate_approval_names(model),
        Some(ApprovalModel::Committed(seq)) => {
            if let Some(encoded) = step_recovery {
                let facts = inline_facts(encoded, run_id)?;
                let model = facts
                    .iter()
                    .find(|fact| {
                        fact.seq == seq
                            && fact.step == Some(plan.step)
                            && fact.kind == RunRowKind::ModelCall.name()
                    })
                    .ok_or(StoreError::InconsistentState)?;
                let content = ApprovalModel::decode(&model.content, &model.digest, model.format)?;
                return plan.validate_approval_names(&content);
            }
            let (content, digest, format): (String, String, i64) = query_as(
                "SELECT content, content_digest, format_version FROM view_run_step
                 WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ?
                   AND run_id = ? AND step = ? AND type = 'model.call'",
            )
            .bind(product_id).bind(target.session_id).bind(target.agent_id)
            .bind(sql_sequence(seq)?).bind(run_id).bind(sql_sequence(plan.step)?)
            .fetch_optional(conn).await.map_err(backend)?
            .ok_or(StoreError::InconsistentState)?;
            plan.validate_approval_names(&ApprovalModel::decode(&content, &digest, format)?)
        }
    }
}

async fn ended_kind(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    block_id: &str,
) -> Result<Option<PendingKind>, StoreError> {
    let start_key = start_key(block_id);
    let row: Option<(String, Option<String>, Option<String>)> = query_as(concat!(
        "SELECT s.kind COLLATE utf8mb4_0900_ai_ci, s.block_kind COLLATE utf8mb4_0900_ai_ci,
                e.kind COLLATE utf8mb4_0900_ai_ci
         FROM run_source_identity AS s FORCE INDEX (run_source_identity_key)
         LEFT JOIN run_source_identity AS e FORCE INDEX (run_source_identity_key)
           ON e.product_id = s.product_id AND e.session_id = s.session_id AND e.agent_id = s.agent_id AND ",
        journal_source_matches!(e, "?"),
        " AND e.run_id = s.run_id AND e.step = s.step AND e.block_call_id = s.block_call_id AND e.seq > s.seq
         WHERE s.session_id = ? AND s.agent_id = ? AND s.product_id = ? AND s.kind IN ('approval.started', 'wait.started') AND ",
        journal_source_matches!(s, "?")
    )).bind(block_id).bind(block_id).bind(target.session_id).bind(target.agent_id).bind(product_id)
        .bind(&start_key).bind(&start_key).fetch_optional(conn).await.map_err(backend)?;

    row.map(|(start, kind, end)| closed_block_kind(&start, kind.as_deref(), end.as_deref())).transpose()
}

async fn end_pending(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    block: &PendingBlock,
    end: &BlockEnd,
) -> Result<(RunVersion, bool), StoreError> {
    let state = read_product_agent_state(conn, target, product_id).await?;
    let version = end_pending_at(conn, target, &state, block, end, None).await?;
    let wake = find_product_target(conn, product_id, target.session_id, target.agent_id).await?.is_some();
    Ok((version, wake))
}

pub(super) async fn end_pending_at(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &super::run_state::AgentState,
    block: &PendingBlock,
    end: &BlockEnd,
    locked: Option<(u64, OpenPointers, super::commit::Settlement)>,
) -> Result<RunVersion, StoreError> {
    let run_id = state.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
    require_active(state, run_id)?;
    let row = PreparedRow::try_from(&end.row(&block.block_id, &block.call_id))?;
    let outcome = match locked {
        // A block's end row merges a verdict into a card whose call triple was
        // masked when the block started; it writes no new model-output text.
        Some((journal_head, open, clock)) => super::commit::write_facts_at(
            conn, target, state, run_id, &[row], &RunWriteGuard::unrestricted(), journal_head, Some(open),
            &Default::default(), Some(clock),
        ).await?,
        None => write_facts(
            conn, target, state, run_id, &[row], &RunWriteGuard::unrestricted(), &Default::default(),
        ).await?,
    };
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        return Err(StoreError::InconsistentState);
    };
    Ok(version)
}

struct Candidate {
    cursor: BlockPatrolCursor,
    product_id: String,
    has_input: bool,
}

fn validate_cursor(kind: BlockPatrolKind, after: Option<&BlockPatrolCursor>) -> Result<(), StoreError> {
    if let Some(cursor) = after
        && (![cursor.session_id.as_str(), cursor.agent_id.as_str(), cursor.product_id.as_str()].into_iter().all(valid_identifier)
            || match kind {
                BlockPatrolKind::Deadline => cursor.deadline.is_none_or(|at| !at.is_finite() || at < 0.0),
                BlockPatrolKind::Inbox => cursor.deadline.is_some(),
            })
    {
        return Err(StoreError::InvalidIdentity);
    }
    Ok(())
}

macro_rules! has_input {
    () => { super::delivery_intake::inbox_has_content!("a.session_id", "a.agent_id", "a.product_id") };
}

async fn read_inbox_status(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    run_id: &str,
    lease: &crate::store::LeaseToken,
    for_yield: bool,
) -> Result<InboxWaitStatus, StoreError> {
    // Use one statement snapshot and database clock for the Run, lease and sources.
    // The later block write still checks the lease after taking the physical lock.
    let row = query(concat!(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = requested.sid AND product_id = owned.lease_product_id) AS archived,
                COALESCE(owned.expires_at > ", comparison_now!(), ", FALSE) AS held,
                a.agent_id IS NOT NULL AS has_agent, ", agent_state_columns!(), ",
                CAST(CASE WHEN ",
        has_input!(),
        " OR (requested.for_yield AND EXISTS (
              SELECT 1 FROM inbox AS notice
               WHERE notice.session_id = a.session_id AND notice.product_id = a.product_id AND notice.agent_id = a.agent_id
                 AND notice.kind = 'system_notice' AND notice.hook_run_id = a.run_id
          )) THEN 1 WHEN requested.for_yield THEN 0
          WHEN EXISTS (SELECT 1 FROM delivery_outbox AS d
                      WHERE d.session_id = a.session_id AND d.product_id = a.product_id AND d.target_agent = a.agent_id
                        AND d.kind IN ('resume', 'subagent_message', 'return_result'))
                  OR EXISTS (SELECT 1 FROM delivery_outbox AS d
                      WHERE d.session_id = a.session_id AND d.product_id = a.product_id AND d.source_agent = a.agent_id AND d.kind = 'create_subagent')
                  OR EXISTS (SELECT 1 FROM background_process AS p
                      WHERE p.session_id = a.session_id AND p.product_id = a.product_id AND p.agent_id = a.agent_id)
                  OR EXISTS (
             SELECT 1 FROM view_agent AS child FORCE INDEX (view_agent_children)
             WHERE child.session_id = a.session_id AND child.product_id = a.product_id AND child.parent_agent_id = a.agent_id
               AND child.creation_state = 'created'
               AND (child.status = 'running' OR (child.status = 'idle' AND EXISTS (
                   SELECT 1 FROM inbox AS i FORCE INDEX (inbox_wake_user)
                   WHERE i.session_id = child.session_id AND i.agent_id = child.agent_id AND i.product_id = child.product_id AND ",
        super::delivery_intake::idle_wake_input!("child.last_outcome"), "
               )))
         ) THEN 2 ELSE 0 END AS SIGNED) AS readiness
         FROM (SELECT ? AS sid, ? AS aid, CAST(? AS UNSIGNED) AS for_yield) AS requested
         LEFT JOIN (SELECT product_id AS lease_product_id, expires_at
                    FROM lease WHERE session_id = ? AND agent_id = ? AND token = ?) AS owned ON TRUE
         LEFT JOIN view_agent AS a ON a.session_id = requested.sid AND a.agent_id = requested.aid
             AND a.product_id = owned.lease_product_id AND a.creation_state = 'created'"
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(for_yield)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&lease.0)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    if row.try_get::<bool, _>("archived").map_err(backend)? {
        return Err(StoreError::SessionArchived);
    }
    if !row.try_get::<bool, _>("held").map_err(backend)? {
        return Err(StoreError::LeaseDenied);
    }
    if !row.try_get::<bool, _>("has_agent").map_err(backend)? {
        return Err(StoreError::AgentNotFound);
    }
    let state = decode_agent_state(&row)?;
    require_active(&state, run_id)?;
    // C-05: the model call may land in the same commit as the wait.
    let readiness: i64 = row.try_get("readiness").map_err(backend)?;
    match readiness {
        1 => Ok(InboxWaitStatus::Ready),
        2 => Ok(InboxWaitStatus::Waitable),
        0 => Ok(InboxWaitStatus::NoSource),
        _ => Err(StoreError::InconsistentState),
    }
}

macro_rules! deadline_candidates {
    ($seek:literal) => {
        concat!(
            "SELECT a.session_id COLLATE utf8mb4_0900_ai_ci, a.agent_id COLLATE utf8mb4_0900_ai_ci,
                    a.block_deadline, FALSE, a.product_id COLLATE utf8mb4_0900_ai_ci
             FROM view_agent AS a FORCE INDEX (view_agent_block_deadline)
             WHERE a.block_deadline IS NOT NULL AND a.block_deadline <= ", comparison_now!(),
            $seek, " ORDER BY a.block_deadline, a.session_id, a.agent_id, a.product_id LIMIT ?"
        )
    };
}

macro_rules! inbox_candidates {
    ($seek:literal) => {
        concat!(
            "SELECT a.session_id COLLATE utf8mb4_0900_ai_ci, a.agent_id COLLATE utf8mb4_0900_ai_ci,
                    a.block_deadline, ", has_input!(), ", a.product_id COLLATE utf8mb4_0900_ai_ci
             FROM view_agent AS a FORCE INDEX (view_agent_block_inbox_wait)
             WHERE a.block_inbox_wait = TRUE ",
            $seek, " ORDER BY a.session_id, a.agent_id, a.product_id LIMIT ?"
        )
    };
}

async fn candidates(
    conn: &mut MySqlConnection,
    kind: BlockPatrolKind,
    limit: u32,
    after: Option<&BlockPatrolCursor>,
) -> Result<Vec<Candidate>, StoreError> {
    type CandidateRow = (String, String, Option<f64>, bool, String);
    let sql = match (kind, after.is_some()) {
        (BlockPatrolKind::Deadline, false) => deadline_candidates!(""),
        (BlockPatrolKind::Deadline, true) => deadline_candidates!(
            " AND (a.block_deadline > ? OR (a.block_deadline = ? AND a.session_id > ?)
                  OR (a.block_deadline = ? AND a.session_id = ? AND a.agent_id > ?)
                  OR (a.block_deadline = ? AND a.session_id = ? AND a.agent_id = ? AND a.product_id > ?))"
        ),
        (BlockPatrolKind::Inbox, false) => inbox_candidates!(""),
        (BlockPatrolKind::Inbox, true) => inbox_candidates!(
            "AND (a.session_id > ? OR (a.session_id = ? AND a.agent_id > ?)
                   OR (a.session_id = ? AND a.agent_id = ? AND a.product_id > ?))"
        ),
    };
    let mut statement = query_as::<_, CandidateRow>(sql);
    match (kind, after) {
        (BlockPatrolKind::Deadline, Some(cursor)) => {
            let deadline = cursor.deadline.ok_or(StoreError::InvalidIdentity)?;
            statement = statement.bind(deadline).bind(deadline).bind(&cursor.session_id)
                .bind(deadline).bind(&cursor.session_id).bind(&cursor.agent_id)
                .bind(deadline).bind(&cursor.session_id).bind(&cursor.agent_id).bind(&cursor.product_id);
        }
        (BlockPatrolKind::Inbox, Some(cursor)) => {
            statement = statement.bind(&cursor.session_id).bind(&cursor.session_id).bind(&cursor.agent_id)
                .bind(&cursor.session_id).bind(&cursor.agent_id).bind(&cursor.product_id);
        }
        _ => {}
    }
    let rows = statement.bind(limit).fetch_all(conn).await.map_err(backend)?;
    Ok(rows.into_iter().map(|(session_id, agent_id, deadline, has_input, product_id)| Candidate {
        cursor: BlockPatrolCursor {
            product_id: product_id.clone(), session_id, agent_id, deadline: if kind == BlockPatrolKind::Deadline { deadline } else { None },
        }, product_id, has_input,
    }).collect())
}

async fn expire_candidate(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Option<BlockPatrolChange>, StoreError> {
    let scoped: Option<(String, String)> = query_as(
        "SELECT a.product_id COLLATE utf8mb4_0900_ai_ci, a.blocks FROM view_agent AS a
         WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ? AND a.creation_state = 'created'
           AND a.status = 'running' AND a.blocks IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block AS b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)
         FOR UPDATE OF a",
    ).bind(target.session_id).bind(target.agent_id).bind(product_id).fetch_optional(&mut *conn).await.map_err(backend)?;
    let Some((product_id, raw)) = scoped else { return Ok(None) };
    let now = comparison_clock(conn).await?;
    let eligible = decode_pending(Some(&raw))?.into_iter()
        .filter_map(|block| block.deadline.filter(|at| *at <= now).map(|at| (at, block)))
        .min_by(|(left, _), (right, _)| left.total_cmp(right));
    let Some((_, block)) = eligible else { return Ok(None) };
    let end = block.kind.timed_out();
    let (version, wake) = end_pending(conn, target, &product_id, &block, &end).await?;
    Ok(Some(BlockPatrolChange {
        session_id: target.session_id.to_owned(), agent_id: target.agent_id.to_owned(), product_id,
        version, wake,
    }))
}

async fn comparison_clock(conn: &mut MySqlConnection) -> Result<f64, StoreError> {
    query_scalar(concat!("SELECT ", comparison_now!()))
        .fetch_one(conn)
        .await
        .map_err(backend)
}
