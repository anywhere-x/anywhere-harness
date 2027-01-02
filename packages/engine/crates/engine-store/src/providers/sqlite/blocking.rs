//! SQLite authority for the current block projection and free-resolution writes.

pub(super) use crate::store::blocking::projection::decode_pending;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::store::{
    ApprovalAnswer, BlockEnd, BlockInvalidArgument, BlockPatrolCursor,
    BlockPatrolKind, BlockPatrolPage, BlockResolution, BlockRun, BlockTarget, BlockingStore,
    InboxWaitStatus, RunCommitOutcome, RunVersion, RunWriteGuard, StoreError, SuspendOutcome,
    SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget, WaitAnswer, admission::VerifiedProduct,
    blocking::{
        facts::start_key,
        projection::{InboxWaitAttempt, PendingBlock, PendingKind, closed_block_kind, retry_expired_inbox_wait},
        valid_block_id,
    },
    commit::{PreparedRow, projection::OpenPointers},
    valid_identifier,
};

use super::{
    SqliteProvider, SqliteStore,
    commit::write_facts,
    run::{Target, read_agent_state, require_active, require_claim},
    wake::wake_target_predicate,
};

mod ai_review;
mod approval_config;
mod patrol;

impl SqliteProvider {
    async fn read_inbox_status(&self, run: BlockRun<'_>, for_yield: bool) -> Result<InboxWaitStatus, StoreError> {
        if ![run.session_id, run.agent_id, run.run_id]
            .into_iter()
            .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.observations.reserve()?;
        let (session_id, agent_id, run_id, lease) = (
            run.session_id.to_owned(), run.agent_id.to_owned(), run.run_id.to_owned(), run.lease.clone(),
        );
        self.observations.run(reservation, move |store| {
            let target = Target { session_id: &session_id, agent_id: &agent_id };
            let tx = store.connection()?.unchecked_transaction()?;
            let state = require_claim(&tx, target, &lease)?;
            require_active(&state, &run_id)?;
            // C-05: the model call may still be in the ride-along buffer and land
            // in the same commit as this wait. The commit projection refuses a
            // wait that is not tied to that call.
            let status = if for_yield {
                let ready: bool = tx.prepare_cached(super::delivery_intake::INBOX_YIELD_CONTENT)?
                    .query_row(params![session_id, agent_id, state.product_id, run_id], |row| row.get(0))?;
                if ready { InboxWaitStatus::Ready } else { InboxWaitStatus::NoSource }
            } else if patrol::inbox_has_content(&tx, target, &state.product_id)? {
                InboxWaitStatus::Ready
            } else {
                // A-07 includes durable sources only. Ordinary user messages
                // cannot be predicted, and stops do not produce any inbox input here.
                // A-07③'s "wakeable task" is D-07's wakeable inbox item: the
                // same `idle_wake_input` predicate every idle wake on this
                // provider uses (the wake flag, and a machine delivery only
                // when the child's last run completed), so the wait criterion
                // is never narrower than the wake it waits for.
                let pending = super::delivery::has_waitable_delivery(&tx, target, &state.product_id)?;
                let active_source: bool = if pending {
                    true
                } else {
                    tx.prepare_cached(concat!(
                        "SELECT EXISTS (SELECT 1 FROM view_agent AS child
                           WHERE child.session_id = ?1 AND child.parent_agent_id = ?2
                             AND child.product_id = ?3 AND child.creation_state = 'created'
                             AND (child.status = 'running' OR (child.status = 'idle' AND EXISTS (
                                SELECT 1 FROM inbox AS i WHERE i.session_id = child.session_id
                                  AND i.agent_id = child.agent_id AND i.product_id = child.product_id
                                  AND ", super::delivery_intake::idle_wake_input!("child.last_outcome"), "
                             )))) OR EXISTS (SELECT 1 FROM background_process
                                              WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3)",
                    ))?.query_row(params![session_id, agent_id, state.product_id], |row| row.get(0))?
                };
                if active_source { InboxWaitStatus::Waitable } else { InboxWaitStatus::NoSource }
            };
            tx.commit()?;
            Ok(status)
        }).await
    }
}

impl BlockingStore for SqliteProvider {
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
        let reservation = self.admissions.reserve()?;
        self.admissions.run(reservation, move |store| store.write(|tx| {
            let main: String = tx.query_row(
                "SELECT agent_id FROM view_agent WHERE product_id = ?1 AND session_id = ?2
                  AND parent_agent_id IS NULL AND creation_state = 'created'",
                params![product.id, session], |row| row.get(0),
            ).optional()?.ok_or(StoreError::AgentNotFound)?;
            authorize_product(tx, Target { session_id: &session, agent_id: &main }, &product)?;
            let agent: Option<String> = tx.query_row(
                "SELECT a.agent_id FROM view_agent a
                 WHERE a.product_id = ?1 AND a.session_id = ?2 AND a.status = 'running'
                   AND a.creation_state = 'created' AND a.blocks IS NOT NULL
                   AND EXISTS (SELECT 1 FROM json_each(a.blocks) b
                               WHERE json_extract(b.value, '$.block_id') = ?3)",
                params![product.id, session, block_id], |row| row.get(0),
            ).optional()?;
            let Some(agent_id) = agent else { return Ok(SessionBlockResolution::NotFound) };
            if update.is_some() && main != agent_id {
                return Ok(SessionBlockResolution::InvalidArgument(BlockInvalidArgument::NotMain));
            }
            let scope = Target { session_id: &session, agent_id: &agent_id };
            let block = read_pending(tx, scope, &product.id)?.into_iter()
                .find(|block| block.block_id == block_id).ok_or(StoreError::InconsistentState)?;
            let end = match answer.into_end(block.kind) {
                Ok(end) => end,
                Err(reason) => return Ok(SessionBlockResolution::InvalidArgument(reason)),
            };
            let (version, wake) = end_pending(tx, scope, &product.id, &block, &end)?;
            let version = if let Some(update) = update {
                let (_, admission) = super::admission::submit_pending(tx, update)?;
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
        let request = ProductResolution::new(target, ProductAnswer::Approval(answer))?;
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| store.resolve_product(request))
            .await
    }

    async fn resolve(
        &self,
        target: BlockTarget<'_>,
        answer: WaitAnswer,
    ) -> Result<BlockResolution, StoreError> {
        let request = ProductResolution::new(target, ProductAnswer::Wait(answer))?;
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| store.resolve_product(request))
            .await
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
        retry_expired_inbox_wait(|expected_step| async move {
            let ids = (session_id.to_owned(), agent_id.to_owned(), product_id.to_owned());
            let reservation = self.observations.reserve()?;
            let (ids, candidate) = self.observations.run(reservation, move |store| {
                let target = Target { session_id: &ids.0, agent_id: &ids.1 };
                let candidate = patrol::probe_inbox_wait(store.connection()?, target, &ids.2)?;
                Ok((ids, candidate))
            }).await?;
            let Some(candidate) = candidate.filter(|ready| ready.matches_step(expected_step.as_ref())) else {
                return Ok(InboxWaitAttempt::NoChange);
            };
            let reservation = self.admissions.reserve()?;
            self.admissions.run(reservation, move |store| {
                store.resolve_inbox_wait_candidate(
                    Target { session_id: &ids.0, agent_id: &ids.1 },
                    &ids.2,
                    &candidate,
                )
            }).await
        }).await
    }

    /// N-04: the bare statement clock (`unixepoch`, no test offset), the one
    /// `database.rs` reserves for facts and new deadlines. The caller forms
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
        let reservation = self.leases.reserve()?;
        self.leases
            .run(reservation, |store| db_clock(store.connection()?))
            .await
    }

    async fn suspend_run_guarded(
        &self,
        run: BlockRun<'_>,
        guard: RunWriteGuard,
    ) -> Result<SuspendOutcome, StoreError> {
        let reservation = self.admissions.reserve()?;
        let (session_id, agent_id, run_id, lease) = (
            run.session_id.to_owned(), run.agent_id.to_owned(), run.run_id.to_owned(), run.lease.clone(),
        );
        self.admissions
            .run(reservation, move |store| {
                store.suspend_blocked(BlockRun {
                    session_id: &session_id, agent_id: &agent_id, run_id: &run_id, lease: &lease,
                }, &guard)
            })
            .await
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
        let reservation = self.admissions.reserve()?;
        let after = after.cloned();
        self.admissions
            .run(reservation, move |store| store.patrol_blocks(kind, limit, after.as_ref()))
            .await
    }
}

impl SqliteStore {
    pub fn approve(
        &mut self,
        target: BlockTarget<'_>,
        answer: ApprovalAnswer,
    ) -> Result<BlockResolution, StoreError> {
        self.resolve_product(ProductResolution::new(target, ProductAnswer::Approval(answer))?)
    }

    pub fn resolve(
        &mut self,
        target: BlockTarget<'_>,
        answer: WaitAnswer,
    ) -> Result<BlockResolution, StoreError> {
        self.resolve_product(ProductResolution::new(target, ProductAnswer::Wait(answer))?)
    }

    pub fn suspend_run(&mut self, run: BlockRun<'_>) -> Result<SuspendOutcome, StoreError> {
        self.suspend_blocked(run, &RunWriteGuard::unrestricted())
    }

    fn suspend_blocked(
        &mut self,
        run: BlockRun<'_>,
        guard: &RunWriteGuard,
    ) -> Result<SuspendOutcome, StoreError> {
        if ![run.session_id, run.agent_id, run.run_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let target = Target { session_id: run.session_id, agent_id: run.agent_id };
        self.write_guarded(guard, |tx| {
            let state = require_claim(tx, target, run.lease)?;
            require_active(&state, run.run_id)?;
            if state.open_model_seq.is_none() {
                return Err(StoreError::RequestConflict);
            }
            if !has_pending(tx, target, &state.product_id)? {
                return Ok(SuspendOutcome::WakeInline(state.version));
            }
            release_for_block(tx, target, run.lease)?;
            Ok(SuspendOutcome::Parked)
        })
    }

    fn resolve_product(&mut self, request: ProductResolution) -> Result<BlockResolution, StoreError> {
        let target = Target { session_id: &request.session_id, agent_id: &request.agent_id };
        self.write_guarded(&RunWriteGuard::unrestricted(), |tx| {
            authorize_product(tx, target, &request.product)?;
            if let Some(block) = read_pending(tx, target, &request.product.id)?
                .into_iter().find(|block| block.block_id == request.block_id) {
                let end = match request.answer.into_end(block.kind) {
                    Ok(end) => end,
                    Err(error) => return Ok(BlockResolution::InvalidArgument(error)),
                };
                let (version, wake) = end_pending(tx, target, &request.product.id, &block, &end)?;
                return Ok(BlockResolution::Resolved { version, wake });
            }
            let Some(kind) = ended_kind(tx, target, &request.product.id, &request.block_id)? else {
                return Ok(BlockResolution::NotFound);
            };
            match request.answer.into_end(kind) {
                Ok(_) => Ok(BlockResolution::AlreadyResolved),
                Err(error) => Ok(BlockResolution::InvalidArgument(error)),
            }
        })
    }
}

struct ProductResolution {
    product: VerifiedProduct,
    session_id: String,
    agent_id: String,
    block_id: String,
    answer: ProductAnswer,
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

impl ProductResolution {
    fn new(target: BlockTarget<'_>, answer: ProductAnswer) -> Result<Self, StoreError> {
        if ![target.session_id, target.agent_id].into_iter().all(valid_identifier)
            || !valid_block_id(target.block_id)
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(Self {
            product: target.product.verify_shape()?,
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            block_id: target.block_id.to_owned(),
            answer,
        })
    }
}

fn authorize_product(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product: &VerifiedProduct,
) -> Result<(), StoreError> {
    let (authorized, owner, archived): (bool, Option<String>, bool) = tx
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?3 AND status = 'enabled'
                    AND product_auth_version = ?4 AND product_key_version = ?5
                    AND unixepoch('subsec') < ?6),
                coalesce(a.product_id, (SELECT other.product_id FROM view_agent other
                    WHERE other.session_id = ?1 AND other.agent_id = ?2
                      AND other.creation_state = 'created' LIMIT 1)),
                EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND product_id = ?3)
             FROM (SELECT 1) AS scope LEFT JOIN view_agent AS a
               ON a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3 AND a.creation_state = 'created'",
        )?
        .query_row(params![target.session_id, target.agent_id, product.id, product.auth_version,
            product.key_version, product.expires_at], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    if !authorized {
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

pub(super) fn project_pending(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    open: Option<&OpenPointers>,
) -> Result<(), StoreError> {
    let blocks: Vec<_> = open.into_iter().flat_map(|open| &open.tools)
        .filter_map(|tool| tool.block.as_ref().filter(|block| block.ended.is_none()))
        .map(|block| &block.block)
        .collect();
    let deadline = blocks.iter().filter_map(|block| block.deadline).reduce(f64::min);
    let inbox = blocks.iter().any(|block| block.kind == PendingKind::InboxWait).then_some(1);
    let blocks = (!blocks.is_empty()).then(|| serde_json::to_string(&blocks)).transpose()
        .map_err(|_| StoreError::InconsistentState)?;
    let count = tx.prepare_cached(
        "UPDATE view_agent SET blocks = ?3, block_deadline = ?4, block_inbox_wait = ?5
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?6",
    )?.execute(params![target.session_id, target.agent_id, blocks, deadline, inbox, product_id])?;
    if count != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

pub(super) fn read_pending(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str,
) -> Result<Vec<PendingBlock>, StoreError> {
    let raw: Option<String> = tx.prepare_cached(
        "SELECT blocks FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
    )?.query_row(params![target.session_id, target.agent_id, product_id], |row| row.get(0))?;
    decode_pending(raw.as_deref())
}


pub(super) fn has_pending(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str,
) -> Result<bool, StoreError> {
    Ok(tx.prepare_cached(
        "SELECT blocks IS NOT NULL FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
    )?.query_row(params![target.session_id, target.agent_id, product_id], |row| row.get(0))?)
}

pub(super) fn release_for_block(
    tx: &Transaction<'_>,
    target: Target<'_>,
    lease: &crate::store::LeaseToken,
) -> Result<(), StoreError> {
    let deleted = tx.prepare_cached(
        concat!("DELETE FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3
               AND expires_at > ", super::database::comparison_now!()),
    )?.execute(params![target.session_id, target.agent_id, lease.0])?;
    if deleted != 1 {
        return Err(StoreError::LeaseDenied);
    }
    Ok(())
}

fn ended_kind(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    block_id: &str,
) -> Result<Option<PendingKind>, StoreError> {
    let row: Option<(String, Option<String>, Option<String>)> = tx.prepare_cached(
        "SELECT s.kind, s.block_kind, e.kind
         FROM run_source_identity AS s LEFT JOIN run_source_identity AS e
           ON e.product_id = s.product_id AND e.session_id = s.session_id AND e.agent_id = s.agent_id
              AND e.source_key = ?4 AND e.run_id = s.run_id AND e.step = s.step
              AND e.block_call_id = s.block_call_id AND e.seq > s.seq
         WHERE s.session_id = ?1 AND s.agent_id = ?2 AND s.source_key = ?3 AND s.product_id = ?5
           AND s.kind IN ('approval.started', 'wait.started')",
    )?.query_row(params![target.session_id, target.agent_id, start_key(block_id), block_id, product_id], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    }).optional()?;

    row.map(|(start, kind, end)| closed_block_kind(&start, kind.as_deref(), end.as_deref())).transpose()
}

fn end_pending(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    block: &PendingBlock,
    end: &BlockEnd,
) -> Result<(RunVersion, bool), StoreError> {
    let state = read_agent_state(tx, target, product_id)?;
    let run_id = state.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
    require_active(&state, run_id)?;
    let row = PreparedRow::try_from(&end.row(&block.block_id, &block.call_id))?;
    let result = write_facts(tx, target, &state, run_id, &[row])?;
    let RunCommitOutcome::Committed { version, .. } = result else {
        return Err(StoreError::InconsistentState);
    };
    let wake = tx.prepare_cached(concat!(
        "SELECT ", wake_target_predicate!(),
        " FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
    ))?.query_row(params![target.session_id, target.agent_id, product_id], |row| row.get(0))?;
    Ok((version, wake))
}

fn db_clock(connection: &Connection) -> Result<f64, StoreError> {
    Ok(connection.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?)
}

fn comparison_clock(connection: &Connection) -> Result<f64, StoreError> {
    Ok(connection.query_row(concat!("SELECT ", super::database::comparison_now!()), [], |row| row.get(0))?)
}
