use std::{collections::{BTreeMap, HashSet}, num::NonZeroU64, time::Instant};

use serde_json::{Map, Value, json};
use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar, row::Row};
use sqlx_mysql::{MySqlConnection, MySql};

use crate::store::{
    BoundaryIntake, BoundaryIntakeOutcome, BoundaryMessage, BoundarySnapshot, FailedStartReceipt, HookNotice, HookNoticeState, OpenRunMode, RunOpening, StartBoundary, StartIntake,
    ClaimedRun, run::RunSnapshotViews, ContextCoordinate, InternalInboxKind, LeaseClaim, LeaseToken, OpenedRun,
    OpenedRunKind, RunClaimStore, RunIntakeStore, RunPurpose, RunSnapshot,
    RunVersion, RunWriteGuard, StepIntake, StoreError, SubjectSpan, ToolState,
    commit::projection::OpenPointers,
    admission::pending_before_next_compaction,
    compaction::usage::intake_usage,
    internal_inbox::InboxDeclaration,
    intake::IntakeRange,
    journal::{JOURNAL_FORMAT_VERSION, PATCH_JOURNAL_FORMAT_VERSION, canonical_object, content_digest},
    observe::projection::{CardWrite, intake_cards},
    run::{EmptyStep, HookAppliedDraft, PlainInput, USER_MESSAGE, config_delta, has_step_boundary, plain_user_message, prepare_hook_input},
    tool_sources::{
        CatalogueConfig, CatalogueReference, catalogue_references, catalogue_source_after,
        expand_catalogue_references, read_definition_tools,
    },
    tool_state::{HOOK_STATE_PREFIX, decode_entry},
    valid_identifier,
};

pub(crate) use crate::store::intake::IntakeFact;

use super::{
    compaction::record_compaction_input,
    database::{Checkout, MysqlProvider, WriteStage, backend, comparison_now, db_now, require_unarchived,
        read_batch::{BatchRead, MAX_IDENTIFIER_BYTES}},
    delivery_intake::{InternalReceived, apply_child_configuration, decode_origin, idle_wake_input},
    internal_inbox::require_product_unarchived,
    lease::{RunClaim, current_lease_product, lock_matching, release_current, require_current},
    observe::{SubagentDetail, TimelineFact, record_subagent_details},
    parent_revision::ParentAdvance,
    replay::begin_read_snapshot,
    run_facts::{FactWrite, WriteLimits, append_intake_facts, read_step_snapshot},
    run_state::{
        AgentState, IntakeBasis, RunSnapshotHead, SnapshotHeadRead, Target, active_run_card_sql,
        decode_locked_intake_state, head_from_guard_row, insert_intake_context, lock_intake_state,
        lock_product_agent_metadata, locked_intake_sql, optional_unsigned, read_product_agent_state_in_snapshot, read_run_snapshot_head,
        require_active, sql_sequence, unsigned,
    },
};

macro_rules! inbox_projection {
    ($outcome:literal) => { concat!(
        "i.arrival, i.source_key COLLATE utf8mb4_0900_ai_ci AS source_key,
                i.title, i.body, COALESCE(i.requested_wake, i.wake) AS requested_wake,
                i.config, i.request_id COLLATE utf8mb4_0900_ai_ci AS request_id,
                i.source_principal, i.metadata, COALESCE(r.received_at, 0E0) AS received_at, i.attachments,
                i.compaction_intent, i.into_model_input, i.kind COLLATE utf8mb4_0900_ai_ci AS kind,
                i.origin, (", idle_wake_input!($outcome), ") AS can_start, i.input_format"
    ) };
}

macro_rules! inbox_columns {
    ($outcome:literal) => { concat!("SELECT /*+ NO_BNL(i) */ ", inbox_projection!($outcome)) };
}

macro_rules! step_inbox_filter {
    ($run:literal) => { concat!(
        "i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
         OR (i.kind = 'system_notice' AND CAST(i.hook_run_id AS BINARY) = CAST(",
        $run, " AS BINARY))"
    ) };
}


#[path = "start_batch.rs"]
mod start_batch;
#[path = "start_queue.rs"]
mod start_queue;
pub(super) use start_queue::{DeliveryQueue, StartPhase, StartQueue};

pub(super) use crate::store::start_queue::StartRequest;

impl RunClaimStore for MysqlProvider {
    async fn claim_lease(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<LeaseClaim, StoreError> {
        if ![product_id, session_id, agent_id, holder].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        self.bounded(async {
            let mut conn = self.begin_locked(session_id).await?;
            let claim = super::lease::claim(&mut conn, product_id, session_id, agent_id, holder).await?;
            conn.commit().await?;
            Ok(claim)
        })
        .await
    }

    async fn claim_run_with_boundary(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        holder: &str,
        prepare_boundary: bool,
        guard: RunWriteGuard,
    ) -> Result<ClaimedRun, StoreError> {
        validate_identity(session_id, agent_id, proposed_run_id)?;
        if !valid_identifier(product_id) || !valid_identifier(holder) {
            return Err(StoreError::InvalidIdentity);
        }
        let mut stage = WriteStage::default();
        let mut group_phase = None;
        let result = self.bounded(async {
            if [product_id, session_id, agent_id, proposed_run_id, holder].iter().all(|id| id.len() <= MAX_IDENTIFIER_BYTES) {
                let request = StartRequest {
                    product_id: product_id.into(), session_id: session_id.into(), agent_id: agent_id.into(),
                    proposed_run_id: proposed_run_id.into(), holder: holder.into(), prepare_boundary, guard: guard.clone(),
                };
                if let Some(outcome) = self.starts.try_group(self, request, &mut group_phase).await? {
                    return Ok(outcome);
                }
            }
            let target = Target { session_id, agent_id };
            let mut conn = self.begin_existing(session_id).await?;
            guard.check()?;
            let (grant, head) = match super::lease::claim_with_head(&mut conn, product_id, session_id, agent_id, holder).await? {
                RunClaim::Granted(grant, head) => (grant, *head),
                RunClaim::Busy => {
                    stage.commit(conn, false).await?;
                    return Ok(ClaimedRun::Busy);
                }
                // No lease was written; nothing to open and nothing to release.
                RunClaim::ProductMismatch => {
                    stage.commit(conn, false).await?;
                    return Ok(ClaimedRun::ProductMismatch);
                }
            };
            // Claim already checked archive state and wrote the locked lease
            // with a fresh deadline. Keep that lock through the final clock check.
            let mode = if prepare_boundary { OpenRunMode::PrepareBoundary } else { OpenRunMode::Direct };
            let opened = open_claimed_run(&mut conn, target, proposed_run_id, &grant.token, &mode, &guard, head).await?;
            // A takeover writes the lease even if it only reads the Run.
            stage.commit(conn, true).await?;
            opened.into_claim(grant)
        }).await;
        let claimed = match group_phase {
            Some(phase) => phase.classify(result),
            None => stage.classify(result),
        }?;
        match &claimed {
            ClaimedRun::Opened { grant, run } if !run.is_main => self.closes.note_child(&grant.token),
            ClaimedRun::Boundary { grant, start } if !start.is_main => self.closes.note_child(&grant.token),
            _ => {}
        }
        Ok(claimed)
    }
}

impl RunIntakeStore for MysqlProvider {
    async fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        validate_identity(session_id, agent_id, run_id)?;
        let result = self
            .bounded(async {
                let target = Target {
                    session_id,
                    agent_id,
                };
                let mut conn = begin_read_snapshot(self).await?;
                let owner = current_lease_product(&mut conn, session_id, agent_id, token).await?;
                require_product_unarchived(&mut conn, &owner, session_id).await?;
                let head = read_run_snapshot_head(&mut conn, target, &owner, SnapshotHeadRead::Recovery).await?;
                require_active(&head.state, run_id)?;
                let snapshot = read_active_snapshot(&mut conn, target, &head, run_id, token).await?;
                conn.commit().await?;
                Ok(snapshot)
            })
            .await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn read_subject_span(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        known: u64,
    ) -> Result<SubjectSpan, StoreError> {
        if !valid_identifier(product_id) {
            return Err(StoreError::InvalidIdentity);
        }
        validate_identity(session_id, agent_id, run_id)?;
        let result = self
            .bounded(async {
                let target = Target {
                    session_id,
                    agent_id,
                };
                let mut conn = begin_read_snapshot(self).await?;
                let owner = current_lease_product(&mut conn, session_id, agent_id, token).await?;
                if owner != product_id {
                    return Err(StoreError::Forbidden);
                }
                require_product_unarchived(&mut conn, &owner, session_id).await?;
                let head = read_run_snapshot_head(&mut conn, target, &owner, SnapshotHeadRead::SubjectSpan).await?;
                require_active(&head.state, run_id)?;
                let version = head.state.version;
                let answers = OpenPointers::answers_between(head.open_pointers()?, known, version.journal_seq);
                conn.commit().await?;
                Ok(SubjectSpan { version, answers })
            })
            .await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn open_run(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
    ) -> Result<Option<OpenedRun>, StoreError> {
        self.open_run_guarded(
            session_id,
            agent_id,
            proposed_run_id,
            token,
            RunWriteGuard::unrestricted(),
        )
        .await
    }

    async fn open_run_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<Option<OpenedRun>, StoreError> {
        match self.open_run_in_mode(session_id, agent_id, proposed_run_id, token, OpenRunMode::Direct, guard).await? {
            RunOpening::Opened(opened) => Ok(opened),
            RunOpening::IdleIntake(_) => Ok(None),
            RunOpening::Boundary(_) | RunOpening::FailedStart(_) => Err(StoreError::InconsistentState),
        }
    }

    async fn open_run_in_mode(
        &self, session_id: &str, agent_id: &str, proposed_run_id: &str, token: &LeaseToken,
        mode: OpenRunMode, guard: RunWriteGuard,
    ) -> Result<RunOpening, StoreError> {
        validate_identity(session_id, agent_id, proposed_run_id)?;
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let target = Target { session_id, agent_id };
                // The first statement locks the session main row through the same
                // fence index as admission. MySQL keeps a non-locking read from
                // before that lock wait, so archive and the credential are the
                // next statement, which starts after the wait.
                let mut conn = self.begin_write().await?;
                let guard_row = read_claim_guard(&mut conn, target, token).await?;
                if !flag(&guard_row, "main_present")? {
                    let mut conn = self.lock_named_after_probe(conn, session_id).await?;
                    let product_id = require_claim(&mut conn, target, token).await?;
                    let head = read_run_snapshot_head(&mut conn, target, &product_id, SnapshotHeadRead::Claim).await?;
                    return finish_open(&mut stage, conn, target, proposed_run_id, token, &mode, &guard, head).await;
                }
                if !flag(&guard_row, "has_lease")? {
                    // The lease join above is not locked. Recheck it after the
                    // wait. A credential that appears only then has no locked
                    // agent head, so a live recheck still cannot open.
                    require_live_lease(&mut conn, target, token).await?;
                    return Err(StoreError::AgentNotFound);
                }
                if !flag(&guard_row, "has_agent")? {
                    return Err(StoreError::AgentNotFound);
                }
                let head = head_from_guard_row(guard_row)?;
                require_live_lease(&mut conn, target, token).await?;
                finish_open(&mut stage, conn, target, proposed_run_id, token, &mode, &guard, head).await
            })
            .await;
        stage.classify(result)
    }

    async fn intake_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<StepIntake, StoreError> {
        self.intake_step_guarded(
            session_id,
            agent_id,
            run_id,
            token,
            RunWriteGuard::unrestricted(),
        )
        .await
    }

    async fn intake_step_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        validate_identity(session_id, agent_id, run_id)?;
        let mut stage = WriteStage::default();
        let mut group_phase = None;
        let result = self
            .bounded(async {
                let target = Target {
                    session_id,
                    agent_id,
                };
                let check = StepCheck::new(session_id, agent_id, run_id, token);
                let probe = if !check.bounded() {
                    check.read_one(self.checkout().await?).await?
                } else {
                    self.step_batcher.read(self, check).await?
                };
                let conn = match probe {
                    StepProbe::Empty(proof) => {
                        if let Some(receipt) = proof.confirm(&guard)? { return Ok(receipt); }
                        self.checkout().await?
                    }
                    StepProbe::Result(product_id) => {
                        let request = ResultIntake {
                            product_id, session_id: session_id.into(), agent_id: agent_id.into(),
                            run_id: run_id.into(), token: token.clone(), guard: guard.clone(),
                        };
                        if let Some(receipt) = self.starts.try_results(self, request, &mut group_phase).await? {
                            return Ok(receipt);
                        }
                        self.checkout().await?
                    }
                    StepProbe::LockedRead(Some(conn)) => conn,
                    _ => self.checkout().await?,
                };
                // Queue behind Stop on the named session lock before taking
                // the main row, then recheck the lease under both locks.
                let mut conn = self.begin_locked_on(conn, session_id).await?;
                let (state, basis, inputs) = lock_step_intake(&mut conn, target, run_id, token).await?;
                let receipt =
                    consume(&mut conn, target, run_id, &state, &inputs, &guard, None, Some(basis)).await?;
                require_current(&mut conn, session_id, agent_id, token).await?;
                stage.commit(conn, !inputs.is_empty()).await?;
                Ok(receipt)
            })
            .await;
        match group_phase {
            Some(phase) => phase.classify(result),
            None => stage.classify(result),
        }
    }
    async fn peek_step_boundary(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken, step: u64,
    ) -> Result<BoundarySnapshot, StoreError> {
        self.peek_step_boundary_with_states(session_id, agent_id, run_id, token, step, None).await
    }

    async fn peek_step_boundary_with_states(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken, step: u64,
        hook_states: Option<BTreeMap<String, Map<String, Value>>>,
    ) -> Result<BoundarySnapshot, StoreError> {
        validate_identity(session_id, agent_id, run_id)?;
        let result = self.bounded(async {
            let target = Target { session_id, agent_id };
            let mut conn = begin_read_snapshot(self).await?;
            let product_id = match current_lease_product(&mut conn, session_id, agent_id, token).await {
                Err(StoreError::LeaseDenied) => {
                    require_unarchived(&mut conn, session_id).await?;
                    return Err(StoreError::LeaseDenied);
                }
                result => result?,
            };
            let state = read_product_agent_state_in_snapshot(&mut conn, target, &product_id).await?;
            require_boundary(&state, run_id, step)?;
            let inputs = read_selected_inputs(&mut conn, target, &state, false, false).await?;
            let compacted: Option<(bool,)> = query_as(
                "SELECT compaction_seq > input_seq FROM hook_boundary_position
                 WHERE product_id = ? AND session_id = ? AND agent_id = ?",
            ).bind(&product_id).bind(session_id).bind(agent_id)
                .fetch_optional(&mut *conn).await.map_err(backend)?;
            let seen_sources: Vec<(String,)> = query_as(
                "SELECT source_key COLLATE utf8mb4_0900_ai_ci FROM run_source_identity
                 WHERE product_id=? AND session_id=? AND agent_id=? AND run_id=? AND step=?
                 AND kind IN ('input.received', 'hook.applied')",
            ).bind(&product_id).bind(session_id).bind(agent_id).bind(run_id).bind(sql_sequence(step)?)
                .fetch_all(&mut *conn).await.map_err(backend)?;
            let pending = if inputs.is_empty() {
                Vec::new()
            } else {
                let baseline = read_intake_baseline(&mut conn, target, &state, false).await?;
                let prepared = prepare_inputs(&inputs, run_id, &state, baseline.config.as_ref(), &RunWriteGuard::unrestricted(), false)?;
                boundary_messages(&inputs, &prepared)?
            };
            // HK-15: the next callback's `state_reads` are answered from the
            // committed tool-state view's `hook:` keys, never a Journal re-read.
            let hook_states = match hook_states {
                Some(states) => states,
                None => read_hook_states(&mut conn, &product_id, target).await?,
            };
            conn.commit().await?;
            Ok(BoundarySnapshot { pending, compacted: compacted.is_some_and(|(value,)| value),
                seen_sources: seen_sources.into_iter().map(|(key,)| key).collect(),
                hook_states })
        }).await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn intake_frozen_step(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
        step: u64, frozen: BoundaryIntake, guard: RunWriteGuard,
    ) -> Result<BoundaryIntakeOutcome, StoreError> {
        validate_identity(session_id, agent_id, run_id)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let target = Target { session_id, agent_id };
            let mut conn = self.begin_locked(session_id).await?;
            let (state, basis) = lock_intake_state(&mut conn, target, token).await?;
            let product_id = &state.product_id;
            require_boundary(&state, run_id, step)?;
            let mut inputs = read_inputs(&mut conn, target, &state).await?;
            frozen.retain_frozen(&mut inputs, |input| input.arrival)?;
            guard.check()?;
            if let Some(failure) = frozen.failure(
                product_id, session_id, agent_id, run_id, token, state.version,
            )? {
                let committed = super::commit::commit_fresh_advancing(
                    &mut conn, target, &failure, ParentAdvance::First, &self.masks,
                ).await?;
                stage.commit(conn, true).await?;
                return Ok(BoundaryIntakeOutcome::Failed(committed));
            }
            append_hook_inputs(&mut conn, target, product_id, run_id, &mut inputs, &frozen).await?;
            let point = format!("step:{step}");
            let applied = Some((frozen.applied.as_slice(), point.as_str()));
            let receipt = consume(&mut conn, target, run_id, &state, &inputs, &guard, applied, Some(basis)).await?;
            require_current(&mut conn, session_id, agent_id, token).await?;
            // The receipt says whether this call wrote a row: inputs, or an
            // adopted state update that was not yet committed (HK-15). A
            // replayed boundary writes nothing and stays a read for classification.
            let wrote = receipt.version.journal_seq > receipt.previous.journal_seq;
            stage.commit(conn, wrote).await?;
            Ok(BoundaryIntakeOutcome::Read(receipt))
        }).await;
        stage.classify(result)
    }

    async fn hook_notice_state(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
    ) -> Result<HookNoticeState, StoreError> {
        validate_identity(session_id, agent_id, run_id)?;
        let result = self.bounded(async {
            let target = Target { session_id, agent_id };
            let mut conn = self.begin_locked(session_id).await?;
            let product_id = require_claim(&mut conn, target, token).await?;
            let pending: Vec<(String,)> = query_as(
                "SELECT source_key COLLATE utf8mb4_0900_ai_ci FROM inbox
                 WHERE product_id=? AND session_id=? AND agent_id=? AND source_key IS NOT NULL",
            ).bind(&product_id).bind(session_id).bind(agent_id).fetch_all(&mut *conn).await.map_err(backend)?;
            let committed: Vec<(String,)> = query_as(
                "SELECT source_key COLLATE utf8mb4_0900_ai_ci FROM run_source_identity
                 WHERE product_id=? AND session_id=? AND agent_id=? AND run_id=? AND kind IN ('input.received', 'hook.applied')",
            ).bind(&product_id).bind(session_id).bind(agent_id).bind(run_id).fetch_all(&mut *conn).await.map_err(backend)?;
            conn.commit().await?;
            Ok(HookNoticeState {
                pending: pending.into_iter().map(|(key,)| key).collect(),
                committed: committed.into_iter().map(|(key,)| key).collect(),
            })
        }).await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn write_hook_notice_with_state(
        &self, session_id: &str, agent_id: &str, notice: &HookNotice<'_>, token: &LeaseToken,
        rows: &[crate::store::RunCommitRow],
    ) -> Result<(bool, Option<crate::store::RunCommitOutcome>), StoreError> {
        validate_identity(session_id, agent_id, notice.run_id)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let target = Target { session_id, agent_id };
            let mut conn = self.begin_locked(session_id).await?;
            let product_id = require_claim(&mut conn, target, token).await?;
            let state = lock_product_agent_metadata(&mut conn, target, &product_id).await?;
            require_active(&state, notice.run_id)?;
            let (seen,): (bool,) = query_as(concat!(
                "SELECT EXISTS(SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
                 WHERE j.product_id=? AND j.session_id=? AND j.agent_id=? AND ", super::run_facts::journal_source_matches!(j, "?"),
                 ") OR EXISTS(SELECT 1 FROM inbox i WHERE i.product_id=? AND i.session_id=? AND i.agent_id=? AND ",
                 super::run_facts::journal_source_matches!(i, "?"), ")",
            )).bind(&product_id).bind(session_id).bind(agent_id).bind(notice.source_key).bind(notice.source_key)
                .bind(&product_id).bind(session_id).bind(agent_id).bind(notice.source_key).bind(notice.source_key)
                .fetch_one(&mut *conn).await.map_err(backend)?;
            let mut written = false;
            if !seen {
                let inserted = query(
                    "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, hook_run_id)
                     VALUES (?, ?, ?, ?, 'system_notice', ?, ?, 0, '{}', ?, '{}', ?)
                     ON DUPLICATE KEY UPDATE arrival = arrival",
                ).bind(&product_id).bind(session_id).bind(agent_id).bind(notice.source_key)
                    .bind(notice.title).bind(notice.body).bind(notice.source_key).bind(notice.run_id)
                    .execute(&mut *conn).await.map_err(backend)?;
                written = inserted.rows_affected() > 0;
            }
            let applied = if written {
                match crate::store::run::prepare_stop_applied(crate::store::RunCommit {
                    product_id: &product_id, session_id, agent_id, run_id: notice.run_id,
                    lease: token, expected: state.version, rows,
                })? {
                    Some(request) => Some(super::commit::commit_fresh(
                        &mut conn, target, &request, &self.masks,
                    ).await?),
                    None => None,
                }
            } else { None };
            require_current(&mut conn, session_id, agent_id, token).await?;
            stage.commit(conn, written).await?;
            Ok((written, applied))
        }).await;
        stage.classify(result)
    }
}

pub(super) use crate::store::run::StepCheck;

use crate::store::start_queue::ResultIntake;
type StepProbe = crate::store::run::StepProbe<Checkout>;

macro_rules! empty_step_conditions {
    () => { "AND a.creation_state = 'created' AND a.status = 'running'
            AND a.open_model_seq IS NULL AND a.step >= 0 AND a.rev >= 0
            AND a.config_seq BETWEEN 1 AND a.folded_through
            AND (a.last_step_end_seq IS NULL OR a.last_step_end_seq BETWEEN 1 AND a.folded_through)
            AND NOT EXISTS (SELECT 1 FROM archive_block AS b WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
            " };
}

// The first eligible kind is only a scheduling hint. The locked read below
// still selects the complete intake range, including notices and compaction.
macro_rules! step_probe_fields {
    () => { concat!("SELECT a.rev, a.folded_through, a.config_seq, a.context_used, l.expires_at - ", comparison_now!(),
        ", CASE WHEN a.parent_agent_id IS NULL THEN a.product_id COLLATE utf8mb4_0900_ai_ci END,
         (SELECT i.kind COLLATE utf8mb4_0900_ai_ci FROM inbox i FORCE INDEX (inbox_run_intake)
          WHERE i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id
            AND (", step_inbox_filter!("a.run_id"), ") LIMIT 1)") };
}

impl BatchRead for StepCheck {
    type Output = StepProbe;
    const SQL: &'static str = concat!(
        step_probe_fields!(),
        " FROM JSON_TABLE(?, '$[*]' COLUMNS (
            ordinal FOR ORDINALITY,
            session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
            agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
            run_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
            token LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[3]' ERROR ON ERROR
         )) AS wanted
         LEFT JOIN lease AS l ON l.session_id = wanted.session_id AND l.agent_id = wanted.agent_id
             AND l.token = wanted.token
         LEFT JOIN view_agent AS a ON a.product_id = l.product_id AND a.session_id = l.session_id
             AND a.agent_id = l.agent_id AND a.run_id = wanted.run_id ",
        empty_step_conditions!(), " ORDER BY wanted.ordinal"
    );

    fn execution_session(&self) -> Option<&str> { self.session() }

    async fn read_one(self, mut conn: Checkout) -> Result<StepProbe, StoreError> {
        let started = Instant::now();
        let row: Option<(i64, i64, i64, Option<i64>, f64, Option<String>, Option<String>)> = query_as(concat!(
            step_probe_fields!(),
            " FROM view_agent AS a JOIN lease AS l USING (product_id, session_id, agent_id)
              WHERE a.session_id = ? AND a.agent_id = ? AND a.run_id = ? AND l.token = ? ",
            empty_step_conditions!(),
        )).bind(self.0).bind(self.1).bind(self.2).bind(self.3)
            .fetch_optional(&mut *conn).await.map_err(backend)?;
        let Some((rev, head, config, used, remaining, product, kind)) = row else {
            return Ok(StepProbe::LockedRead(Some(conn)));
        };
        let probe = StepProbe::classify(EmptyStep((rev, head, config, used, remaining), started), product, kind);
        if matches!(probe, StepProbe::LockedRead(_)) { return Ok(StepProbe::LockedRead(Some(conn))); }
        conn.finish_autocommit_read().await?;
        Ok(probe)
    }

    async fn read_batch(mut conn: Checkout, json: String) -> Result<Vec<StepProbe>, StoreError> {
        // MySQL fixes its clock at statement start. Charge all elapsed time through
        // receipt by each caller, including any wait after the shared query.
        let started = Instant::now();
        type Row = (Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<f64>, Option<String>, Option<String>);
        let rows = query_as::<_, Row>(Self::SQL).bind(json).fetch_all(&mut *conn).await.map_err(backend)?;
        conn.finish_autocommit_read().await?;
        Ok(rows.into_iter().map(|row| match row {
            (Some(rev), Some(head), Some(config), used, Some(remaining), product, kind) =>
                StepProbe::classify(EmptyStep((rev, head, config, used, remaining), started), product, kind),
            _ => StepProbe::LockedRead(None),
        }).collect())
    }
}

fn validate_identity(session_id: &str, agent_id: &str, run_id: &str) -> Result<(), StoreError> {
    if [session_id, agent_id, run_id]
        .into_iter()
        .all(valid_identifier)
    {
        Ok(())
    } else {
        Err(StoreError::InvalidIdentity)
    }
}

fn flag(row: &sqlx_mysql::MySqlRow, name: &str) -> Result<bool, StoreError> {
    row.try_get(name).map_err(backend)
}

async fn finish_open(
    stage: &mut WriteStage,
    mut conn: super::database::Checkout,
    target: Target<'_>,
    proposed_run_id: &str,
    token: &LeaseToken,
    mode: &OpenRunMode,
    guard: &RunWriteGuard,
    head: RunSnapshotHead,
) -> Result<RunOpening, StoreError> {
    let result = open_claimed_run(&mut conn, target, proposed_run_id, token, mode, guard, head).await?;
    let has_writes = match &result {
        RunOpening::Opened(run) => run.as_ref().is_none_or(|opened| opened.kind == OpenedRunKind::Started),
        RunOpening::FailedStart(_) | RunOpening::IdleIntake(_) => true,
        RunOpening::Boundary(_) => false,
    };
    stage.commit(conn, has_writes).await?;
    Ok(result)
}

async fn read_claim_guard(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<sqlx_mysql::MySqlRow, StoreError> {
    // One locking read of the session main row and the agent. The fence index
    // is the same queue admission, compaction and withdraw already use.
    // `FOR UPDATE OF m, a` does not lock `lease`; every lease writer takes this
    // main row first. Archive and expiry are not decided here: a non-locking
    // read inside this statement cannot see a commit that landed while it waited.
    query(concat!(
        "SELECT /*+ JOIN_FIXED_ORDER() */
                m.agent_id IS NOT NULL AS main_present,
                CASE WHEN m.product_id = a.product_id THEN m.journal_head END AS session_head,
                l.token IS NOT NULL AS has_lease,
                a.agent_id IS NOT NULL AS has_agent,
                a.status COLLATE utf8mb4_0900_ai_ci AS status,
                a.run_id COLLATE utf8mb4_0900_ai_ci AS run_id,
                a.step, a.rev, a.folded_through, a.config_seq, a.context_used, a.model_metrics, a.context_archive_seq, a.open_model_seq,
                a.last_step_end_seq, a.environment_notice_step,
                CASE WHEN a.status = 'running' AND a.blocks IS NULL THEN a.step_recovery END AS step_recovery,
                JSON_VALUE(a.config_sources, '$.mcps' RETURNING SIGNED ERROR ON ERROR) AS mcp_config_source,
                a.parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id,
                a.last_outcome COLLATE utf8mb4_0900_ai_ci AS last_outcome,
                a.product_id COLLATE utf8mb4_0900_ai_ci AS product_id,
                a.blocks IS NOT NULL AS has_pending,
                CASE WHEN a.status = 'running' AND a.blocks IS NULL THEN a.config END AS config,
                CASE WHEN a.status = 'running' AND a.blocks IS NULL THEN a.tool_sources END AS tool_sources,
                a.open_model_outcome COLLATE utf8mb4_0900_ai_ci AS open_model_outcome,
                CASE WHEN a.status = 'running' AND a.blocks IS NULL AND a.open_model_seq IS NOT NULL
                     THEN a.open_tools END AS open_tools,
                a.run_purpose COLLATE utf8mb4_0900_ai_ci AS run_purpose,
                a.compaction_count, a.compaction_intent_seq, a.reactive_overflow_step, a.rewind_seq,
                a.reactive_compaction_outcome COLLATE utf8mb4_0900_ai_ci AS reactive_compaction_outcome,
                CASE WHEN a.status = 'running' AND a.blocks IS NULL THEN a.last_model_transport END AS last_model_transport
         FROM (SELECT 1) AS scope
         LEFT JOIN view_agent AS m FORCE INDEX (view_agent_session_fence)
           ON m.main_session_id = ? AND m.parent_agent_id IS NULL AND m.creation_state = 'created'
         LEFT JOIN lease AS l
           ON l.session_id = ? AND l.agent_id = ? AND l.token = ?
         LEFT JOIN view_agent AS a
           ON a.session_id = l.session_id AND a.agent_id = l.agent_id AND a.product_id = l.product_id
          AND a.creation_state = 'created'
         FOR UPDATE OF m, a",
    ))
    .bind(target.session_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_one(conn)
    .await
    .map_err(backend)
}

/// Archive and the credential, read after the session row is locked. This
/// statement does not wait: writers of both queue on that row. Its read view
/// starts after the guard's lock wait. A block is enough (AR-03); the clock
/// rejects a credential that expired during the wait.
async fn require_live_lease(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    let (archived, live): (bool, bool) = query_as(concat!(
        "SELECT EXISTS (SELECT 1 FROM archive_block AS b
                        WHERE b.product_id = l.product_id AND b.session_id = l.session_id) AS archived,
                IF(l.expires_at > ", comparison_now!(), ", TRUE, FALSE) AS live
         FROM (SELECT 1) AS scope
         LEFT JOIN lease AS l
           ON l.session_id = ? AND l.agent_id = ? AND l.token = ?
         FOR SHARE OF l",
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    if live {
        Ok(())
    } else {
        Err(StoreError::LeaseDenied)
    }
}

async fn require_claim(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<String, StoreError> {
    if !lock_matching(conn, target.session_id, target.agent_id, token).await? {
        require_unarchived(conn, target.session_id).await?;
        return Err(StoreError::LeaseDenied);
    }
    current_lease_product(conn, target.session_id, target.agent_id, token).await
}

// The caller holds the session, agent and lease locks in this transaction.
async fn open_claimed_run(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    proposed_run_id: &str,
    token: &LeaseToken,
    mode: &OpenRunMode,
    guard: &RunWriteGuard,
    mut head: RunSnapshotHead,
) -> Result<RunOpening, StoreError> {
    let basis = head.intake_basis.take();
    let state = &head.state;
    let result = match state.status.as_str() {
        "running" => {
            if matches!(mode, OpenRunMode::Frozen(_)) {
                return Err(StoreError::RequestConflict);
            }
            guard.check()?;
            let opened = if head.has_pending()? { None }
                else { Some(resume(conn, target, &head, token).await?) };
            RunOpening::Opened(opened)
        }
        "idle" => {
            if state.parent_agent_id.is_some() && state.version.journal_seq <= 1 {
                return Err(StoreError::AgentNotFound);
            }
            let session_head = match head.session_head {
                Some(head) => head,
                None => super::commit::read_session_head(conn, &state.product_id, target.session_id).await?,
            };
            if session_head < state.version.journal_seq {
                return Err(StoreError::InconsistentState);
            }
            start(conn, target, state, session_head, head.rewind_seq()?, proposed_run_id, token, mode, guard, basis).await?
        }
        _ => return Err(StoreError::InconsistentState),
    };
    match &result {
        RunOpening::Opened(Some(opened)) if opened.kind == OpenedRunKind::Resumed => guard.check()?,
        RunOpening::Opened(Some(_)) | RunOpening::Boundary(_) | RunOpening::FailedStart(_) => {},
        RunOpening::Opened(None) | RunOpening::IdleIntake(_) => {
            // IB-06: no waking input was consumed. Release only this credential.
            guard.check()?;
            release_current(conn, target.session_id, target.agent_id, token).await?;
        }
    }
    Ok(result)
}

async fn resume(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    head: &RunSnapshotHead,
    token: &LeaseToken,
) -> Result<OpenedRun, StoreError> {
    let state = &head.state;
    let run_id = state
        .run_id
        .as_deref()
        .ok_or(StoreError::InconsistentState)?;
    require_active(state, run_id)?;
    let snapshot = read_active_snapshot(conn, target, head, run_id, token).await?;
    Ok(OpenedRun {
        kind: OpenedRunKind::Resumed,
        start_transition: None,
        is_main: state.parent_agent_id.is_none(),
        run_id: run_id.to_owned(),
        snapshot,
        wall_sampled_at: tokio::time::Instant::now(),
    })
}

pub(super) async fn require_active_run_card(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
) -> Result<(), StoreError> {
    let active_card = sqlx_core::query_scalar::query_scalar::<_, bool>(
        concat!("SELECT ", active_run_card_sql!("?", "?", "?", "?", "?", "?", "?")),
    )
    .bind(&state.product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(run_id)
    .bind(run_id)
    .bind(run_id)
    .bind(sql_sequence(state.version.journal_seq)?)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if !active_card {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn read_active_snapshot(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    head: &RunSnapshotHead,
    run_id: &str,
    token: &LeaseToken,
) -> Result<RunSnapshot, StoreError> {
    let state = &head.state;
    match head.active_run_card {
        Some(true) => {}
        Some(false) => return Err(StoreError::InconsistentState),
        None => require_active_run_card(conn, target, state, run_id).await?,
    }
    let tool_sources = crate::store::tool_sources::ToolSourceSummaries::decode(head.tool_sources_summary()?)?
        .into_catalogue();
    let (open_step, last_step_ended) =
        read_step_snapshot(conn, target, state, run_id, head.open_pointers()?).await?;
    let RunSnapshotViews { context_coordinates, context, tool_state } =
        read_snapshot_views(conn, target, &state.product_id, None).await?;
    let environment_notice_committed = open_step.is_none()
        && state.environment_notice_step == Some(state.step);
    let (database_now, elapsed_wall_seconds, archive_directory_known_empty) = sample_wall_under_lease(conn, target, token).await?;
    Ok(RunSnapshot {
        version: state.version,
        step: state.step,
        environment_notice_committed,
        open_step,
        last_step_ended,
        context,
        context_coordinates,
        compaction: head.compaction()?,
        // The persisted declaration is the baseline for the next config patch; the
        // Runtime view is recovered from the generation recorded when it was read.
        // The configuration is present exactly when the agent has one: a Run
        // started by a machine delivery before any product input declared one
        // (D-07) reads with an empty view; either without the other is damaged.
        config: runtime_config(head.config_declaration()?.as_ref())?.unwrap_or_default(),
        config_seq: state.config_seq,
        tool_state,
        last_model_transport: head.last_model_transport(run_id)?,
        elapsed_wall_seconds,
        database_now,
        archive_directory_known_empty,
        tool_sources,
    })
}

pub(super) async fn read_catalogue_config(
    conn: &mut MySqlConnection, target: Target<'_>, product_id: &str, seq: NonZeroU64,
) -> Result<CatalogueConfig, StoreError> {
    let (kind, content, digest, format) =
        read_catalogue_fact(conn, target, product_id, seq).await?;
    CatalogueConfig::read(seq, &kind, &content, &digest, format)
}

async fn read_catalogue_fact(
    conn: &mut MySqlConnection, target: Target<'_>, product_id: &str, seq: NonZeroU64,
) -> Result<(String, String, String, i64), StoreError> {
    let (kind, content, digest, format): (String, String, String, i64) = query_as(
        "SELECT type COLLATE utf8mb4_0900_ai_ci, content, content_digest, format_version FROM journal
         WHERE product_id=? AND session_id=? AND agent_id=? AND seq=?",
    ).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(sql_sequence(seq.get())?)
        .fetch_optional(conn).await.map_err(backend)?.ok_or(StoreError::InconsistentState)?;
    Ok((kind, content, digest, format))
}

pub(super) async fn expand_tool_sources(
    conn: &mut MySqlConnection, target: Target<'_>, product_id: &str, seq: u64, value: Value,
) -> Result<Value, StoreError> {
    let mut configs = std::collections::BTreeMap::new();
    let mut definitions = std::collections::BTreeMap::new();
    for reference in catalogue_references(&value, seq)? {
        match reference {
            CatalogueReference::Config(reference) => {
                let config = read_catalogue_config(conn, target, product_id, reference).await?;
                configs.insert(reference, config);
            }
            CatalogueReference::Definition(reference) => {
                let row = read_catalogue_fact(conn, target, product_id, reference).await?;
                definitions.insert(reference, row);
            }
        }
    }
    expand_catalogue_references(value, seq, |reference, kind, name| match reference {
        CatalogueReference::Config(reference) => configs
            .get(&reference)
            .and_then(|config| config.tools.get(name))
            .cloned()
            .ok_or(StoreError::InconsistentState),
        CatalogueReference::Definition(reference) => {
            let (row_kind, content, digest, format) =
                definitions.get(&reference).ok_or(StoreError::InconsistentState)?;
            read_definition_tools(kind, name, row_kind, content, digest, *format)
        }
    })
}

async fn require_unused_run_id(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    run_id: &str,
) -> Result<(), StoreError> {
    let used: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM run_identity
                       WHERE product_id = ? AND session_id = ? AND run_id = ?)",
    )
    .bind(product_id)
    .bind(session_id)
    .bind(run_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    if used {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

pub(super) async fn register_run_id(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    run_id: &str,
) -> Result<(), StoreError> {
    query("INSERT INTO run_identity (product_id, session_id, run_id) VALUES (?, ?, ?)")
        .bind(product_id)
        .bind(session_id)
        .bind(run_id)
        .execute(conn)
        .await
        .map_err(super::internal_inbox::identity_insert_error)?;
    Ok(())
}

async fn start(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    session_head: u64,
    rewind_seq: Option<u64>,
    run_id: &str,
    token: &LeaseToken,
    mode: &OpenRunMode,
    guard: &RunWriteGuard,
    basis: Option<IntakeBasis>,
) -> Result<RunOpening, StoreError> {
    let mut inputs = read_inputs(conn, target, state).await?;
    if let OpenRunMode::Frozen(StartIntake { boundary: frozen, .. }) = mode {
        frozen.retain_frozen(&mut inputs, |input| input.arrival)?;
    }
    // A next-generation input the resolver refuses can never wake a Run.
    // It is retired by the same transaction that reads the batch, so a
    // refusal beside a valid input does not block it, and a batch of
    // only refusals leaves the agent idle.
    if inputs.is_empty() {
        return Ok(RunOpening::Opened(None));
    }
    let empty_snapshot = basis.as_ref().is_some_and(|basis| basis.empty_snapshot);
    let mut baseline = match basis {
        Some(basis) => IntakeBaseline::decode(basis, state)?,
        None => read_intake_baseline(conn, target, state, false).await?,
    };
    baseline.session_head = Some(session_head);
    let mut prepared = prepare_inputs(&inputs, run_id, state, baseline.config.as_ref(), guard, false)?;
    let waking = inputs.iter().zip(&prepared).position(|(input, prepared)| input.can_start && !is_config_update(input) && prepared.is_ok() && match mode {
        OpenRunMode::Frozen(StartIntake { trigger_arrival, .. }) => input.arrival == *trigger_arrival,
        _ => true,
    });
    let Some(waking) = waking else {
        // IB-06. No content was consumed. `open_claimed_run` releases only this
        // credential. The one exception is a refusal: recording it is how the
        // input leaves the inbox, and it neither starts nor resumes anything.
        let (inputs, prepared): (Vec<_>, Vec<_>) = inputs.iter().zip(prepared)
            .filter(|(input, result)| is_config_update(input) || result.is_err())
            .unzip();
        if !inputs.is_empty() {
            let receipt = write_intake(conn, target, None, state, &inputs, prepared, baseline, None, guard, None, None).await?;
            if inputs.iter().any(|input| is_config_update(input)) {
                return Ok(RunOpening::IdleIntake(receipt.into()));
            }
        }
        return Ok(RunOpening::Opened(None));
    };
    let purpose = if inputs.iter().zip(&prepared).filter(|(input, result)| !is_config_update(input) && result.is_ok()).all(|(input, _)| input.compaction_intent) {
        RunPurpose::CompactionOnly
    } else {
        RunPurpose::Normal
    };
    if matches!(mode, OpenRunMode::PrepareBoundary) {
        let trigger = &inputs[waking];
        let config = if is_patch(trigger) || uses_inherited_config(trigger) {
            let effective = prepared[..=waking].iter().rev()
                .filter_map(|result| result.as_ref().ok())
                .find_map(|input| input.config.as_ref())
                .or(baseline.config.as_ref());
            runtime_config(effective)?
        } else if trigger.kind == USER_MESSAGE && trigger.origin.is_none() {
            start_hook_config(trigger, state.parent_agent_id.as_deref(), None, guard)?
        } else if trigger.kind == USER_MESSAGE {
            prepare_input(trigger, "", state.parent_agent_id.as_deref(), baseline.config.as_ref(), None, guard, false)?.config
        } else {
            baseline.config.clone()
        };
        if let Some(config) = config.filter(has_step_boundary) {
            require_unused_run_id(conn, &state.product_id, target.session_id, run_id).await?;
            require_current(conn, target.session_id, target.agent_id, token).await?;
            guard.check()?;
            // HK-15: the execution-start callback reads back the states an
            // earlier Run of this agent committed, from the view.
            let hook_states = read_hook_states(conn, &state.product_id, target).await?;
            return Ok(RunOpening::Boundary(Box::new(StartBoundary {
                trigger_arrival: trigger.arrival, is_main: state.parent_agent_id.is_none(), config,
                snapshot: BoundarySnapshot { pending: boundary_messages(&inputs, &prepared)?, compacted: false, seen_sources: HashSet::new(), hook_states },
            })));
        }
    }
    if let OpenRunMode::Frozen(StartIntake { boundary: frozen, .. }) = mode {
        guard.check()?;
        let original_count = inputs.len();
        append_hook_inputs(conn, target, &state.product_id, run_id, &mut inputs, frozen).await?;
        for input in &inputs[original_count..] {
            prepared.push(Ok(prepare_input(input, run_id, state.parent_agent_id.as_deref(), None, None, guard, false)?));
        }
    }
    let start = IntakeRunStart { waking: &inputs[waking], purpose };
    let selected: Vec<_> = inputs.iter().collect();
    // HK-15: a frozen start carries the adopted answers of its execution-start
    // callback, committed after the Run's own inputs under the `exec_start` point.
    let applied = match mode {
        OpenRunMode::Frozen(StartIntake { boundary: frozen, .. }) => Some((frozen.applied.as_slice(), "exec_start")),
        _ => None,
    };
    let receipt = write_intake(conn, target, Some(run_id), state, &selected, prepared, baseline, Some(start), guard, applied, None).await?;
    if let Some(failure) = mode.startup_failure(&state.product_id, target.session_id, target.agent_id, run_id, token, receipt.version)? {
        // Intake has already admitted this transaction, and has already raised a
        // subagent's parent for it (SV-10). The terminal still checks the lease.
        // A startup-failure batch projects no model-output card.
        let closed = super::commit::commit_fresh_advancing(
            conn, target, &failure, ParentAdvance::AlreadyAdvanced, &Default::default(),
        ).await?;
        return FailedStartReceipt::from_commit(receipt, closed);
    }
    // The receipt already holds the new, stamped context entries. Intake only
    // adds user messages and notices, after the existing context and summaries.
    // The claim checked both scope indexes under the session fence. An
    // intake that wrote tool state still needs the post-write projection.
    let views = if empty_snapshot && receipt.tool_state.is_empty() {
        RunSnapshotViews::default()
    } else {
        read_snapshot_views(conn, target, &state.product_id, Some(receipt.previous.journal_seq)).await?
    };
    let clock = sample_wall_under_lease(conn, target, token).await?;
    views.started_run(run_id, state.parent_agent_id.is_none(), purpose, rewind_seq,
        state.context_archive_seq, receipt, clock)
}

async fn sample_wall_under_lease(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<(f64, f64, bool), StoreError> {
    // Called after snapshot assembly. The final execution-right check and
    // elapsed time use the same fresh database clock sample.
    let (held, now, started_at, empty): (bool, f64, Option<f64>, bool) = query_as(concat!(
        "SELECT COALESCE(l.expires_at > ", comparison_now!(), ", FALSE), ", db_now!(), ", a.started_at, ",
        crate::store::run::empty_archive_directory_sql!(),
        " FROM view_agent AS a LEFT JOIN lease AS l
             ON l.product_id = a.product_id AND l.session_id = a.session_id AND l.agent_id = a.agent_id
         WHERE l.token = ? AND a.session_id = ? AND a.agent_id = ?",
    ))
    .bind(&token.0)
    .bind(target.session_id)
    .bind(target.agent_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    if !held {
        return Err(StoreError::LeaseDenied);
    }
    crate::store::run::sample_clock(now, started_at).map(|(now, elapsed)| (now, elapsed, empty))
}

struct InboxInput {
    arrival: i64,
    source_key: String,
    title: String,
    body: String,
    requested_wake: bool,
    config: String,
    request_id: String,
    source_principal: String,
    metadata: Option<String>,
    received_at: f64,
    attachments: Option<String>,
    compaction_intent: bool,
    into_model_input: bool,
    kind: String,
    origin: Option<String>,
    can_start: bool,
    /// Declared format of the inbox row. 1 is legacy, 2 carries a full
    /// declaration, and 3 carries a patch.
    input_format: i64,
}

fn require_boundary(state: &AgentState, run_id: &str, step: u64) -> Result<(), StoreError> {
    require_active(state, run_id)?;
    if state.open_model_seq.is_some() || state.step != step {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

/// The hook reads the configuration the Run would execute with. A
/// next-generation row derives that view from its declaration; every other
/// row is its own view, read as before.
fn start_hook_config(
    waking: &InboxInput,
    parent: Option<&str>,
    current: Option<&Map<String, Value>>,
    guard: &RunWriteGuard,
) -> Result<Option<Map<String, Value>>, StoreError> {
    let config = if next_generation(waking) {
        match prepare_input(waking, "", parent, current, None, guard, false)? {
            PreparedIntakeInput { runtime: Some(runtime), .. } => Some(runtime),
            _ => runtime_config(current)?,
        }
    } else if waking.kind == USER_MESSAGE {
        if waking.origin.is_none() { Some(decode_config(&waking.config)?) }
        else { prepare_input(waking, "", parent, current, None, guard, false)?.config }
    } else {
        current.cloned()
    };
    Ok(config.filter(has_step_boundary))
}

/// The pending rows a start hook may see. A refused row will never be read,
/// so it is not offered; the refusal itself is what the hook would veto.
fn boundary_messages(
    inputs: &[InboxInput],
    prepared: &[Result<PreparedIntakeInput, &'static str>],
) -> Result<Vec<BoundaryMessage>, StoreError> {
    inputs.iter().zip(prepared).filter(|(_, result)| result.is_ok()).map(|(input, _)| Ok(BoundaryMessage {
        arrival: input.arrival, kind: InternalInboxKind::from_stored(&input.kind)?.as_str(),
        source_key: input.source_key.clone(), title: input.title.clone(),
        body: if is_pending_compaction(input) { String::new() } else { input.body.clone() },
        product_input: (input.kind == USER_MESSAGE && input.origin.is_none())
            .then(|| crate::store::run::BoundaryProductInput::from_inbox(
                &input.request_id, input.input_format, input.compaction_intent, &input.body,
            )).transpose()?,
    })).collect()
}

async fn append_hook_inputs(
    conn: &mut MySqlConnection, target: Target<'_>, product_id: &str, run_id: &str, inputs: &mut Vec<InboxInput>, frozen: &BoundaryIntake,
) -> Result<(), StoreError> {
    if frozen.injections.is_empty() {
        return Ok(());
    }
    let (received_at,): (f64,) = query_as(concat!("SELECT ", db_now!()))
        .fetch_one(&mut *conn).await.map_err(backend)?;
    for injection in &frozen.injections {
        let key = &injection.source_key;
        let (seen,): (bool,) = query_as(concat!(
            "SELECT EXISTS(SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
             WHERE j.product_id=? AND j.session_id=? AND j.agent_id=? AND ", super::run_facts::journal_source_matches!(j, "?"),
            ") OR EXISTS(SELECT 1 FROM inbox i WHERE i.product_id=? AND i.session_id=? AND i.agent_id=? AND ",
            super::run_facts::journal_source_matches!(i, "?"), ")",
        )).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(key).bind(key)
            .bind(product_id).bind(target.session_id).bind(target.agent_id).bind(key).bind(key)
            .fetch_one(&mut *conn).await.map_err(backend)?;
        if seen {
            continue;
        }
        let inserted = query(
            "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, hook_run_id)
             VALUES (?, ?, ?, ?, 'system_notice', ?, ?, 0, '{}', ?, '{}', ?)",
        ).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(key).bind(&injection.title).bind(&injection.body).bind(key).bind(run_id)
            .execute(&mut *conn).await.map_err(backend)?;
        let arrival = i64::try_from(inserted.last_insert_id()).map_err(|_| StoreError::InconsistentState)?;
        inputs.push(InboxInput {
            arrival, source_key: key.clone(), title: injection.title.clone(), body: injection.body.clone(),
            requested_wake: false, config: "{}".into(), request_id: key.clone(), source_principal: "{}".into(),
            metadata: None, received_at, attachments: None, compaction_intent: false, into_model_input: true,
            kind: "system_notice".into(), origin: None, can_start: false,
            input_format: crate::store::admission::INTERNAL_INPUT_FORMAT,
        });
    }
    Ok(())
}

async fn read_inputs(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
) -> Result<Vec<InboxInput>, StoreError> {
    read_selected_inputs(conn, target, state, false, true).await
}

async fn lock_step_intake(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    run_id: &str,
    token: &LeaseToken,
) -> Result<(AgentState, IntakeBasis, Vec<InboxInput>), StoreError> {
    // The session fence is already held. Visit lease and agent before selecting
    // arrivals, and lock the matching inbox rows by primary key. Send the
    // potentially large agent config only once, including when there is no input.
    let started = Instant::now();
    let rows = query(locked_intake_sql!(
        "NO_BNL(i)",
        "CASE WHEN selected.arrival <=> selected.first_arrival THEN a.config END",
        concat!(", ", inbox_projection!("a.last_outcome")),
        concat!(" LEFT JOIN LATERAL (
            SELECT i.arrival, MIN(i.arrival) OVER () AS first_arrival
            FROM inbox AS i FORCE INDEX (inbox_run_intake)
            WHERE i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id
              AND a.status = 'running' AND a.open_model_seq IS NULL AND a.run_id = ?
              AND (", step_inbox_filter!("a.run_id"), ")
            LIMIT 18446744073709551615
          ) AS selected ON TRUE
          LEFT JOIN inbox AS i FORCE INDEX (PRIMARY) ON i.arrival = selected.arrival
          LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival"),
        " ORDER BY i.arrival FOR UPDATE OF l, a, i"
    ))
    .bind(run_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    let (state, basis) = decode_locked_intake_state(conn, target, token, started, rows.first()).await?;
    require_active(&state, run_id)?;
    if state.open_model_seq.is_some() {
        return Err(StoreError::RequestConflict);
    }
    let mut inputs = Vec::with_capacity(rows.len());
    for row in rows {
        if row.try_get::<Option<i64>, _>("arrival").map_err(backend)?.is_some() {
            inputs.push(inbox_input(row).map_err(backend)?);
        }
    }
    pending_before_next_compaction(&mut inputs, |input| (input.input_format, input.compaction_intent));
    Ok((state, basis, inputs))
}

/// CP-13. The caller has fenced the lease and checked the open-step boundary.
pub(super) async fn consume_manual_compaction(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    guard: &RunWriteGuard,
) -> Result<StepIntake, StoreError> {
    let inputs = read_selected_inputs(conn, target, state, true, true).await?;
    consume(conn, target, run_id, state, &inputs, guard, None, None).await
}

fn inbox_input(row: sqlx_mysql::MySqlRow) -> Result<InboxInput, sqlx_core::error::Error> {
    Ok(InboxInput {
        arrival: row.try_get("arrival")?,
        source_key: row.try_get("source_key")?,
        title: row.try_get("title")?,
        body: row.try_get("body")?,
        requested_wake: row.try_get("requested_wake")?,
        config: row.try_get("config")?,
        request_id: row.try_get("request_id")?,
        source_principal: row.try_get("source_principal")?,
        metadata: row.try_get("metadata")?,
        received_at: row.try_get("received_at")?,
        attachments: row.try_get("attachments")?,
        compaction_intent: row.try_get("compaction_intent")?,
        into_model_input: row.try_get("into_model_input")?,
        kind: row.try_get("kind")?,
        origin: row.try_get("origin")?,
        can_start: row.try_get("can_start")?,
        input_format: row.try_get("input_format")?,
    })
}

async fn read_selected_inputs(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    manual_only: bool,
    locking: bool,
) -> Result<Vec<InboxInput>, StoreError> {
    let index = if manual_only { "inbox_compaction_intake" } else { "inbox_run_intake" };
    let filter = if manual_only {
        "i.kind = 'user_message' AND i.compaction_intent = TRUE"
    } else {
        // HK-14: the current run's own hook notices (veto rows) are read by the
        // next ordinary intake; notices owned by any other run stay untouched.
        step_inbox_filter!("?")
    };
    let columns = inbox_columns!("?");
    let scope = format!("i.product_id = ? AND i.session_id = ? AND i.agent_id = ? AND ({filter})");
    let sql = if locking {
        // A locking scan of the secondary inbox index waited on other sessions'
        // rows. Materialize only the indexed arrival selection (LIMIT prevents
        // merging), then lock the selected rows by primary key under the session fence.
        format!("{columns}
            FROM (SELECT i.arrival FROM inbox AS i FORCE INDEX ({index})
                  WHERE {scope} LIMIT 18446744073709551615) AS selected
            STRAIGHT_JOIN inbox AS i FORCE INDEX (PRIMARY) ON i.arrival = selected.arrival
            LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
            ORDER BY i.arrival FOR UPDATE OF i")
    } else {
        format!("{columns}
            FROM inbox AS i FORCE INDEX ({index})
            LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
            WHERE {scope} ORDER BY i.arrival")
    };
    let mut statement = query(&sql)
        .bind(state.last_outcome.as_deref())
        .bind(&state.product_id)
        .bind(target.session_id)
        .bind(target.agent_id);
    if !manual_only {
        statement = statement.bind(state.run_id.as_deref());
    }
    let mut inputs = statement.try_map(inbox_input).fetch_all(conn).await.map_err(backend)?;
    pending_before_next_compaction(&mut inputs, |input| (input.input_format, input.compaction_intent));
    Ok(inputs)
}

/// Intake of one batch under an active Run. Empty boundaries can return
/// without reading the configuration or the statement-size limit.
async fn consume(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    inputs: &[InboxInput],
    guard: &RunWriteGuard,
    applied: Option<(&[HookAppliedDraft], &str)>,
    basis: Option<IntakeBasis>,
) -> Result<StepIntake, StoreError> {
    if inputs.is_empty() && applied.is_none_or(|(answers, _)| answers.is_empty()) {
        guard.check()?;
        return Ok(StepIntake::unchanged(state.version, state.config_seq, state.context_used));
    }
    let baseline = match basis {
        Some(basis) => IntakeBaseline::decode(basis, state)?,
        None => read_intake_baseline(conn, target, state, true).await?,
    };
    let prepared = if inputs.is_empty() {
        Vec::new()
    } else {
        prepare_inputs(inputs, run_id, state, baseline.config.as_ref(), guard, true)?
    };
    let selected: Vec<_> = inputs.iter().collect();
    write_intake(conn, target, Some(run_id), state, &selected, prepared, baseline, None, guard, applied, None).await
}

struct IntakeBaseline {
    parent_revision: Option<i64>,
    config: Option<Map<String, Value>>,
    occurred_at: f64,
    limits: WriteLimits,
    session_head: Option<u64>,
}

impl IntakeBaseline {
    fn decode(basis: IntakeBasis, state: &AgentState) -> Result<Self, StoreError> {
        let config = basis.config.as_deref().map(decode_config).transpose()?;
        if config.is_some() != (state.config_seq != 0) {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self {
            config,
            occurred_at: basis.occurred_at,
            limits: WriteLimits::for_packet(basis.packet)?,
            session_head: basis.session_head,
            parent_revision: basis.parent_revision,
        })
    }
}

async fn read_intake_baseline(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    include_session_head: bool,
) -> Result<IntakeBaseline, StoreError> {
    let (raw_config, occurred_at, packet, session_head, parent_revision): (Option<String>, f64, i64, Option<i64>, Option<i64>) = query_as(concat!(
        "SELECT a.config, ", db_now!(), ", CAST(@@SESSION.max_allowed_packet AS SIGNED),
                CASE WHEN ? THEN (
                    SELECT main.journal_head FROM view_agent AS main
                    WHERE main.product_id = a.product_id AND main.main_session_id = a.session_id
                      AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
                ) END, ", super::run_state::intake_parent_revision!(), "
         FROM view_agent AS a WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?",
    ))
    .bind(include_session_head)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&state.product_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    IntakeBaseline::decode(IntakeBasis {
        empty_snapshot: false,
        parent_revision,
        config: raw_config,
        occurred_at,
        packet,
        session_head: optional_unsigned(session_head)?,
    }, state)
}

fn prepare_inputs(
    inputs: &[InboxInput],
    run_id: &str,
    state: &AgentState,
    baseline: Option<&Map<String, Value>>,
    guard: &RunWriteGuard,
    mid_run: bool,
) -> Result<Vec<Result<PreparedIntakeInput, &'static str>>, StoreError> {
    let mut current = baseline.cloned();
    let mut prepared = Vec::with_capacity(inputs.len());
    for input in inputs {
        let candidate = if is_patch(input) {
            match patch_candidate(input, current.as_ref()) {
                Ok(candidate) => Some(candidate),
                Err(reason) => {
                    prepared.push(Err(reason));
                    continue;
                }
            }
        } else {
            if uses_inherited_config(input) && current.is_none() {
                prepared.push(Err("config: no effective configuration"));
                continue;
            }
            if let Some(reason) = refusal(input) {
                prepared.push(Err(reason));
                continue;
            }
            None
        };
        let value = prepare_input(input, run_id, state.parent_agent_id.as_deref(), current.as_ref(), candidate, guard, mid_run)?;
        if let Some(config) = value.config.as_ref() {
            current = Some(config.clone());
        }
        prepared.push(Ok(value));
    }
    Ok(prepared)
}

/// Persist the prepared inputs. A Run-less intake carries only refusal facts.
///
/// `applied` is HK-15's boundary: the adopted state updates of one read point
/// and that point's name. Each becomes one `hook.applied` row after every
/// `input.received` of this batch, in the same transaction.
async fn write_intake(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    run_id: Option<&str>,
    state: &AgentState,
    inputs: &[&InboxInput],
    prepared: Vec<Result<PreparedIntakeInput, &'static str>>,
    baseline: IntakeBaseline,
    run_start: Option<IntakeRunStart<'_>>,
    guard: &RunWriteGuard,
    applied: Option<(&[HookAppliedDraft], &str)>,
    deferred: Option<&mut start_batch::Draft>,
) -> Result<StepIntake, StoreError> {
    let IntakeBaseline { mut config, occurred_at, limits, session_head, parent_revision } = baseline;
    let prior_labels = state.parent_agent_id.is_none()
        .then(|| crate::store::observe::subagent_labels(config.as_ref()));
    let mut receipt = StepIntake::unchanged(state.version, state.config_seq, state.context_used);
    // HK-15: validate every adopted answer before the first write, so an
    // invalid one leaves the transaction with nothing to roll back. A state row
    // names a Run and its read point; an idle batch has neither, so it can
    // carry none. A replayed boundary finds the rows it already committed and
    // drops them here: it then reports no change at all (IB-03, V-26).
    let applied = match applied {
        Some((answers, point)) => {
            let run_id = run_id.ok_or(StoreError::RequestConflict)?;
            Some((pending_hook_applied(conn, target, &state.product_id, run_id, point, answers).await?, run_id, point))
        }
        None => None,
    };
    let applied_count = applied.as_ref().map_or(0, |(answers, ..)| answers.len());
    if inputs.is_empty() && applied_count == 0 {
        guard.check()?;
        return Ok(receipt);
    }
    // One document revision per intake, one Journal sequence per fact.
    receipt.version.revision = receipt
        .version
        .revision
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    // The session fence protects the sequence range until the final projection.
    // Use the locked parent revision for both assignments. MySQL does not
    // specify the assignment order for multi-table updates.
    let head = session_head.ok_or(StoreError::InconsistentState)?;
    if head == 0 || head < state.version.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    if let Some(parent) = &state.parent_agent_id {
        let revision = parent_revision.and_then(|n| n.checked_add(1)).filter(|n| *n > 0)
            .ok_or(StoreError::InconsistentState)?;
        receipt.parent_revision = Some(crate::store::observe::docs::ParentRevision {
            agent_id: parent.clone(), revision,
        });
    }
    let range = (!inputs.is_empty()).then(|| IntakeRange::new(
        state.version, head, inputs.len(), run_start.is_some(), applied_count,
    )).transpose()?;
    receipt.version.journal_seq = head;
    // We already hold the session, claim, agent and selected inbox rows.
    guard.check()?;
    // Every fact of this intake is written together afterwards: the journal rows in one
    // statement, their timeline cards in another. They share one timestamp and revision,
    // and `seq` is explicit, so collecting first changes no ordering or identity.
    let mut facts: Vec<IntakeFact> = Vec::with_capacity(inputs.len() + 1);
    let step = if let Some(start) = &run_start {
        let run_id = run_id.ok_or(StoreError::InconsistentState)?;
        if deferred.is_none() {
            register_run_id(conn, &state.product_id, target.session_id, run_id).await?;
        }
        let waking = start.waking;
        let kind = if is_pending_compaction(waking) { "compact" } else { waking.kind.as_str() };
        let seq = next_seq(&mut receipt.version)?;
        let trigger_input_seq = crate::store::run::trigger_input_seq(seq, inputs.iter().map(|input| input.arrival), waking.arrival)?;
        let content = json!({
            "title": waking.title,
            "trigger_input_seq": trigger_input_seq,
            "purpose": start.purpose,
            "trigger": { "kind": kind, "request_id": waking.request_id },
        })
        .to_string();
        facts.push(IntakeFact {
            seq, step: None, kind: "run.started", format_version: JOURNAL_FORMAT_VERSION, digest: content_digest(&content), content, source_key: None, delivery_digest: None,
            run_id: Some(run_id.to_owned()),
        });
        0
    } else {
        state.step
    };
    if deferred.is_none() {
        delete_selected_inputs(conn, target, inputs, limits).await?;
    }
    receipt.messages.reserve(inputs.len());
    receipt.message_coordinates.reserve(inputs.len());
    let mut last_config = None;
    let mut mcp_config_source = state.mcp_config_source;
    let mut permission_metadata = None;
    // The Runtime view in force before the input being read. V-19 compares two
    // such views, never two declarations: a declaration keeps the model and the
    // system prompt under `agent`/`models`, so comparing declarations would
    // never notice a changed request basis.
    let mut previous_runtime = runtime_config(config.as_ref())?;
    let mut contexts: Vec<(u64, Value)> = Vec::with_capacity(inputs.len());
    for (input, result) in inputs.iter().zip(prepared) {
        let prepared = match result {
            Ok(prepared) => prepared,
            Err(reason) => {
                let content = rejected_content(input, reason);
                facts.push(IntakeFact {
                    seq: next_seq(&mut receipt.version)?, step: None, kind: "input.rejected",
                    format_version: JOURNAL_FORMAT_VERSION, digest: content_digest(&content), content,
                    source_key: Some(input.source_key.clone()), delivery_digest: None, run_id: None,
                });
                continue;
            }
        };
        let seq = next_seq(&mut receipt.version)?;
        if !prepared.tool_state_update.is_empty() {
            let run_id = run_id.ok_or(StoreError::InconsistentState)?;
            receipt.tool_state.extend(crate::store::tool_state::tool_state_changes(
                &prepared.tool_state_update, run_id, step,
            ));
        }
        let enters_context = input.into_model_input
            && (input.kind != USER_MESSAGE || !input.body.is_empty() || input.attachments.is_some());
        // The view this input leaves in force: its own derived view when it
        // changed the configuration, otherwise the one it found in force.
        let effective_runtime = prepared.runtime.as_ref().or(prepared.config.as_ref());
        if let Some(effective) = effective_runtime.or(previous_runtime.as_ref()) {
            receipt.context_used = intake_usage(
                receipt.context_used, previous_runtime.as_ref(), effective,
                enters_context.then_some(&prepared.message),
            );
        }
        let source_bytes = prepared.content.len();
        let format_version = if is_patch(input) {
            PATCH_JOURNAL_FORMAT_VERSION
        } else {
            JOURNAL_FORMAT_VERSION
        };
        if input.compaction_intent {
            record_compaction_input(
                conn,
                target,
                &state.product_id,
                run_id.ok_or(StoreError::InconsistentState)?,
                seq,
                &prepared.content,
                format_version,
            )
            .await?;
            receipt.intent_through = Some(seq);
        }
        facts.push(IntakeFact {
            seq,
            step: run_id.map(|_| step),
            kind: "input.received",
            format_version,
            digest: content_digest(&prepared.content),
            content: prepared.content,
            source_key: Some(input.source_key.clone()),
            delivery_digest: prepared.digest,
            run_id: run_id.map(str::to_owned),
        });
        if enters_context {
            let mut message = prepared.message;
            crate::store::commit::projection::stamp_context_message(&mut message, occurred_at);
            contexts.push((seq, message));
        }
        if let Some(effective) = prepared.config {
            mcp_config_source = catalogue_source_after(
                mcp_config_source,
                config.as_ref().and_then(|config| config.get("mcps")),
                effective.get("mcps"),
                NonZeroU64::new(seq).filter(|_| is_patch(input)).map(|seq| (seq, source_bytes)),
            );
            receipt.config_seq = seq;
            previous_runtime = Some(match prepared.runtime {
                Some(runtime) => runtime,
                None => effective.clone(),
            });
            config = Some(effective);
            last_config = Some(input);
        }
        if prepared.update_permissions {
            permission_metadata = input.metadata.as_deref();
        }
    }
    // HK-15: the adopted state updates follow every `input.received` of this
    // batch, in handler declaration order, at the same revision and time as
    // the inputs they rode in with. Every answer here is one this transaction
    // has yet to commit; a step_boundary state row is no tool card's patch.
    if let Some((answers, run_id, point)) = applied.as_ref() {
        let run_id = run_id.to_owned();
        let point = point.to_owned();
        for answer in answers {
            let source_key = answer.applied_source_key(&run_id, &point);
            let state_value = answer.state.as_ref().ok_or(StoreError::RequestConflict)?;
            let content = hook_applied_content(answer, state_value);
            facts.push(IntakeFact {
                seq: next_seq(&mut receipt.version)?, step: Some(step), kind: "hook.applied",
                format_version: JOURNAL_FORMAT_VERSION, digest: content_digest(&content), content,
                source_key: Some(source_key), delivery_digest: None, run_id: Some(run_id.to_owned()),
            });
            // The in-memory increment Runtime applies to its committed view.
            receipt.tool_state.push(crate::store::hook_state_change(&answer.hook_id, state_value, &run_id, step)?);
        }
    }
    if range.is_some_and(|range| receipt.version != range.version) {
        return Err(StoreError::InconsistentState);
    }
    if let Some(draft) = deferred {
        let valid = match (run_start.as_ref(), inputs) {
            (Some(_), [input]) => facts.len() == 2 && last_config.is_some() && start_batch::eligible_input(input),
            (None, [input]) => facts.len() == 1 && last_config.is_none() && start_batch::eligible_result(input)
                && permission_metadata.is_none() && mcp_config_source == state.mcp_config_source,
            _ => false,
        };
        if !valid || !receipt.tool_state.is_empty() || receipt.intent_through.is_some() || contexts.len() != 1 {
            return Err(StoreError::RequestConflict);
        }
        let (seq, message) = contexts.pop().ok_or(StoreError::InconsistentState)?;
        receipt.message_coordinates.push(ContextCoordinate { seq, idx: 0 });
        receipt.messages.push(message);
        if run_start.is_some() {
            receipt.config = previous_runtime;
            draft.config = canonical_object(config.as_ref().ok_or(StoreError::InconsistentState)?);
        }
        draft.facts = facts;
        draft.mcp_config_source = mcp_config_source.map(|v| sql_sequence(v.get())).transpose()?;
        draft.update_permissions = permission_metadata.is_some();
        return Ok(receipt);
    }
    // Journal rows, then their timeline cards, then the context entries: one statement each.
    // Nothing between these tables depends on write order (no trigger, no foreign key); the
    // timestamp and revision were fixed above, before any row was written.
    // A refusal belongs to no Run, so it is written separately from the Run's own facts.
    let owned: Vec<_> = facts.iter().filter(|fact| fact.run_id.is_some())
        .map(|fact| (fact.seq, fact.format_version, FactWrite {
            kind: fact.kind, step: fact.step, source_key: fact.source_key.as_deref(), content: &fact.content,
            digest: &fact.digest, call_id: None, batch: None, delivery_digest: fact.delivery_digest.as_deref(),
        })).collect();
    if let Some(run_id) = run_id.filter(|_| !owned.is_empty()) {
        append_intake_facts(conn, target, &state.product_id, run_id, occurred_at, &owned, limits).await?;
    }
    append_standalone_inputs(conn, target, &state.product_id, &facts, occurred_at, limits).await?;
    insert_timeline_cards(conn, target, state, &facts, receipt.version.revision, occurred_at, limits).await?;
    insert_intake_context(conn, target, &state.product_id, &contexts, limits).await?;
    for (seq, _) in &contexts {
        receipt.message_coordinates.push(ContextCoordinate { seq: *seq, idx: 0 });
    }
    receipt.messages.extend(contexts.into_iter().map(|(_, message)| message));
    super::tool_state::apply(conn, &state.product_id, target.session_id, target.agent_id, &receipt.tool_state).await?;
    let effective_child = last_config.filter(|input| {
        next_generation(input)
            || is_patch(input)
            || input.origin.is_some()
            || config.as_ref().is_some_and(|c| c.contains_key(crate::store::workspace::STATE))
    })
        .and_then(|_| config.as_ref().map(canonical_object));
    let started = run_start.is_some();
    let projection = IntakeProjection {
        run_id,
        run_start,
        config: effective_child.as_deref().or_else(|| last_config.map(|input| input.config.as_str())),
        request_id: last_config.map(|input| input.request_id.as_str()),
        principal: last_config.map(|input| input.source_principal.as_str()),
        permission_metadata,
        mcp_config_source,
        mcp_config_source_changed: mcp_config_source != state.mcp_config_source,
    };
    project_intake(conn, target, &state.product_id, &receipt, projection, occurred_at, sql_sequence(head)?).await?;
    if let Some(prior_labels) = prior_labels
        && last_config.is_some()
        && let changed = crate::store::observe::changed_subagent_labels(&prior_labels, config.as_ref())
        && !changed.is_empty()
    {
        let changed = serde_json::to_string(&changed).map_err(|_| StoreError::InconsistentState)?;
        query(
            "UPDATE view_agent SET subagent_change_rev = ?
             WHERE product_id = ? AND session_id = ? AND parent_agent_id = ?
               AND definition_name IN (
                 SELECT name FROM JSON_TABLE(?, '$[*]' COLUMNS (
                   name VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$'
                 )) AS labels
               )",
        ).bind(sql_sequence(receipt.version.revision)?).bind(&state.product_id)
            .bind(target.session_id).bind(target.agent_id).bind(changed)
            .execute(&mut *conn).await.map_err(backend)?;
    }
    if last_config.is_some() || started {
        // A Mailbox input may wake a new Run with its previous configuration.
        receipt.config = previous_runtime;
    }
    Ok(receipt)
}

/// The refusals of one intake: facts that belong to no Run and no step. Written
/// in the same transaction as the Run's own facts, under the same timestamp and
/// revision, with `run_id IS NULL` so the timeline and replay never attribute
/// them to a Run.
async fn append_standalone_inputs(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    facts: &[IntakeFact],
    occurred_at: f64,
    limits: WriteLimits,
) -> Result<(), StoreError> {
    let standalone: Vec<_> = facts.iter().filter(|fact| fact.run_id.is_none()).collect();
    if standalone.is_empty() {
        return Ok(());
    }
    let limits = limits.reserve(product_id.len() + target.session_id.len() + target.agent_id.len() + 64);
    for chunk in limits.chunks(&standalone, |fact| {
        fact.kind.len() + fact.source_key.as_deref().map_or(0, str::len) + fact.content.len() + fact.digest.len() + 160
    }) {
        let values: Vec<_> = chunk.iter().map(|fact| Ok((fact, sql_sequence(fact.seq)?)))
            .collect::<Result<_, StoreError>>()?;
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step, source_key,
                occurred_at, format_version, content, content_digest, call_id, commit_first_seq,
                commit_revision, delivery_digest) ",
        );
        statement.push_values(values, |mut out, (fact, seq)| {
            out.push_bind(product_id).push_bind(target.session_id)
                .push_bind(target.agent_id)
                .push_bind(seq)
                .push_bind(fact.kind)
                .push_bind(Option::<&str>::None)
                .push_bind(Option::<i64>::None)
                .push_bind(fact.source_key.as_deref())
                .push_bind(occurred_at)
                .push_bind(fact.format_version)
                .push_bind(fact.content.as_str())
                .push_bind(fact.digest.as_str())
                .push_bind(Option::<&str>::None)
                .push_bind(Option::<i64>::None)
                .push_bind(Option::<i64>::None)
                .push_bind(Option::<&str>::None);
        });
        let inserted = statement.build().execute(&mut *conn).await.map_err(super::internal_inbox::identity_insert_error)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

async fn delete_selected_inputs(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    inputs: &[&InboxInput],
    limits: WriteLimits,
) -> Result<(), StoreError> {
    // The locking selection already owns these exact input rows. Each chunk
    // uses their primary keys, and every deletion stays in the intake transaction.
    let limits = limits.reserve(target.session_id.len() + target.agent_id.len() + 64);
    // A decimal i64 needs at most 20 bytes, plus a comma in the JSON array.
    for chunk in limits.chunks(inputs, |_| 21) {
        let arrivals = chunk.iter().map(|input| input.arrival).collect::<Vec<_>>();
        let arrivals = serde_json::to_string(&arrivals).map_err(|_| StoreError::InconsistentState)?;
        let deleted = query(
            "DELETE i FROM JSON_TABLE(?, '$[*]' COLUMNS (arrival BIGINT PATH '$' ERROR ON ERROR)) AS ids
             STRAIGHT_JOIN inbox AS i FORCE INDEX (PRIMARY) ON i.arrival = ids.arrival
             WHERE i.session_id = ? AND i.agent_id = ?",
        )
        .bind(arrivals)
        .bind(target.session_id)
        .bind(target.agent_id)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
        if deleted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

struct PreparedIntakeInput {
    tool_state_update: Map<String, Value>,
    /// The complete configuration declaration this input leaves persisted.
    config: Option<Map<String, Value>>,
    /// The Runtime view derived from `config` by the next-generation
    /// resolver. `None` for a legacy input, whose declaration is its own
    /// Runtime view.
    runtime: Option<Map<String, Value>>,
    content: String,
    message: Value,
    digest: Option<String>,
    update_permissions: bool,
}

/// Whether this inbox row is a next-generation product input: its configuration
/// is a complete declaration that `catalog_config::resolve` turns into the
/// Runtime view when the row is read. Internal rows (`input_format = 1`)
/// keep their own configuration contract.
fn next_generation(input: &InboxInput) -> bool {
    matches!(input.input_format, crate::store::admission::PENDING_INPUT_FORMAT | crate::store::admission::CONFIG_UPDATE_INPUT_FORMAT)
        && input.kind == USER_MESSAGE
        && input.origin.is_none()
}

fn is_config_update(input: &InboxInput) -> bool {
    crate::store::admission::is_config_update(input.input_format)
}

fn is_pending_compaction(input: &InboxInput) -> bool {
    crate::store::admission::is_pending_compaction(input.input_format, input.compaction_intent)
}

fn uses_inherited_config(input: &InboxInput) -> bool {
    input.input_format == crate::store::admission::INHERITED_CONFIG_INPUT_FORMAT
        && input.kind == USER_MESSAGE
        && input.origin.is_none()
}

fn is_patch(input: &InboxInput) -> bool {
    matches!(input.input_format, crate::store::admission::PATCH_INPUT_FORMAT | crate::store::admission::CONFIG_UPDATE_PATCH_INPUT_FORMAT)
        && input.kind == USER_MESSAGE
        && input.origin.is_none()
}

fn patch_candidate(
    input: &InboxInput,
    current: Option<&Map<String, Value>>,
) -> Result<Map<String, Value>, &'static str> {
    let patch = decode_config(&input.config).map_err(|_| "config_patch: expected an object")?;
    let empty = Map::new();
    let candidate = crate::store::config_patch::apply_input(current.unwrap_or(&empty), &patch)?;
    crate::store::catalog_config::resolve(&candidate)?;
    Ok(candidate)
}

/// The composed candidate of a next-generation input: its own complete
/// declaration, without the inherited workspace state the resolver does not
/// read. Pure, so the same verdict serves the waking selection and the intake
/// transaction without a second source of truth.
fn candidate(input: &InboxInput) -> Result<Map<String, Value>, StoreError> {
    let mut full = decode_config(&input.config)?;
    full.remove(crate::store::workspace::STATE);
    Ok(full)
}

/// The public, safe reason a next-generation input cannot be applied, or `None`
/// when it can. The reason is a compile-time string from the resolver, so it
/// names a field and never carries a configuration value or a credential.
fn refusal(input: &InboxInput) -> Option<&'static str> {
    if !next_generation(input) {
        return None;
    }
    match candidate(input) {
        Ok(candidate) => crate::store::catalog_config::resolve(&candidate).err(),
        // A row that is not a JSON object cannot be applied either; it is
        // refused with the generic reason rather than failing the batch.
        Err(_) => Some("config: expected an object"),
    }
}

/// `journal-core-fields.md#input.rejected`. The refusal is recorded with the
/// identity the caller already holds (`request_id`, `received_at`) and a safe
/// reason; the declared configuration and the body stay out of it.
fn rejected_content(input: &InboxInput, reason: &'static str) -> String {
    json!({
        "request_id": input.request_id,
        "received_at": input.received_at,
        "kind": if is_config_update(input) {
            "config_update"
        } else if is_pending_compaction(input) {
            "compact"
        } else {
            "message"
        },
        "error": { "code": "INVALID_CONFIG", "message": reason },
    })
    .to_string()
}

/// Recover the Runtime configuration according to the format recorded at intake.
fn runtime_config(declaration: Option<&Map<String, Value>>) -> Result<Option<Map<String, Value>>, StoreError> {
    use crate::store::admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT};

    let Some(declaration) = declaration else { return Ok(None) };
    let mut config = declaration.clone();
    match config.remove(CONFIG_INPUT_FORMAT) {
        None => Ok(Some(config)),
        Some(format) if format.as_i64() == Some(PENDING_INPUT_FORMAT) => {
            crate::store::catalog_config::resolve(&config)
                .map(Some)
                .map_err(|_| StoreError::InconsistentState)
        }
        Some(_) => Err(StoreError::InconsistentState),
    }
}

fn prepare_input(
    input: &InboxInput,
    run_id: &str,
    parent: Option<&str>,
    current: Option<&Map<String, Value>>,
    patch_candidate: Option<Map<String, Value>>,
    guard: &RunWriteGuard,
    mid_run: bool,
) -> Result<PreparedIntakeInput, StoreError> {
    if uses_inherited_config(input) {
        let plain = PlainInput {
            inbox_arrival: Some(input.arrival),
            title: &input.title, request_id: &input.request_id, wake: input.requested_wake,
            source_principal: &input.source_principal, metadata: input.metadata.as_deref(),
        };
        let (message, content) = if is_pending_compaction(input) {
            (Value::Null, plain.encode_compaction(input.received_at, &input.body, None, false)?)
        } else {
            let mut message = plain_user_message(&input.body, input.received_at, input.attachments.as_deref())?;
            // M-11. Stamped before the content encodes the message.
            if mid_run {
                crate::store::run::mark_mid_run(&mut message);
            }
            let content = plain.encode_received(&message, None, input.compaction_intent, input.into_model_input)?;
            (message, content)
        };
        return Ok(PreparedIntakeInput {
            config: None, runtime: None, content, message, digest: None, update_permissions: false, tool_state_update: Map::new(),
        });
    }
    if input.kind == USER_MESSAGE && input.origin.is_none() {
        let patch = patch_candidate.is_some();
        let mut full = match patch_candidate {
            Some(candidate) => candidate,
            None => decode_config(&input.config)?,
        };
        full.remove(crate::store::workspace::STATE);
        let catalog = next_generation(input) || patch;
        if catalog {
            if let Some(baseline) = current {
                crate::store::config_patch::reuse_equivalent_secrets(baseline, &mut full, guard.config_secrets())?;
            }
            use crate::store::admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT};
            full.insert(CONFIG_INPUT_FORMAT.into(), Value::from(PENDING_INPUT_FORMAT));
        }
        let full_delta = (!patch).then(|| config_delta(&full, current));
        crate::store::workspace::inherit(&mut full, current)?;
        // Equivalent declarations still deliver the message. Only a change
        // becomes a new source for the effective configuration.
        let (changed, delta) = if patch {
            let declaration = |config: Option<&Map<String, Value>>| {
                let mut config = config.cloned().unwrap_or_default();
                config.remove(crate::store::admission::CONFIG_INPUT_FORMAT);
                config.remove(crate::store::workspace::STATE);
                config
            };
            let delta = crate::store::config_patch::diff(
                &declaration(current), &declaration(Some(&full)), &crate::store::ByteEqual,
            )?.map(Value::Object);
            (delta.is_some(), delta)
        } else {
            let changed = !catalog || Some(&full) != current;
            (changed, full_delta.filter(|_| changed))
        };
        let runtime = if catalog && changed {
            runtime_config(Some(&full))?
        } else {
            None
        };
        let compact = is_pending_compaction(input);
        let message = if compact {
            Value::Null
        } else {
            let mut message = plain_user_message(&input.body, input.received_at, input.attachments.as_deref())?;
            // M-11. Same pre-encode stamp as the inherited-config path.
            if mid_run {
                crate::store::run::mark_mid_run(&mut message);
            }
            message
        };
        let plain = PlainInput {
            inbox_arrival: Some(input.arrival),
            title: &input.title, request_id: &input.request_id, wake: input.requested_wake,
            source_principal: &input.source_principal, metadata: input.metadata.as_deref(),
        };
        let content = if compact {
            plain.encode_compaction(input.received_at, &input.body, delta.as_ref(), patch)?
        } else if is_config_update(input) {
            plain.encode_config_update(input.received_at, delta.as_ref(), patch)?
        } else if patch {
            plain.encode_patch_received(&message, delta.as_ref(), input.compaction_intent, input.into_model_input)?
        } else {
            plain.encode_received(&message, delta.as_ref(), input.compaction_intent, input.into_model_input)?
        };
        return Ok(PreparedIntakeInput {
            config: changed.then_some(full), runtime, content, message, digest: None, update_permissions: false, tool_state_update: Map::new(),
        });
    }
    let kind = InternalInboxKind::from_stored(&input.kind)?;
    if kind == InternalInboxKind::SystemNotice {
        let (message, content) = prepare_hook_input(run_id, &input.source_key, &input.title, &input.body, input.received_at);
        return Ok(PreparedIntakeInput { config: None, runtime: None, content, message, digest: None, update_permissions: false, tool_state_update: Map::new() });
    }
    let user = kind == InternalInboxKind::UserMessage;
    let (origin, envelope) = decode_origin(kind, input.requested_wake,
        input.origin.as_deref().ok_or(StoreError::InconsistentState)?)?;
    if (user && (parent.is_none() || parent != origin.agent_id()))
        || input.compaction_intent || !input.into_model_input || input.attachments.is_some()
    {
        return Err(StoreError::InconsistentState);
    }
    let declared = user.then(|| decode_config(&input.config)).transpose()?;
    let principal = (input.source_principal != "{}").then(|| decode_config(&input.source_principal))
        .transpose()?.map(Value::Object);
    let metadata = input.metadata.as_deref().map(decode_config).transpose()?.map(Value::Object);
    let digest = InboxDeclaration {
        kind, request_id: &input.request_id, title: &input.title, body: &input.body,
        wake: input.requested_wake, config: declared.clone().map(Value::Object),
        principal: principal.clone(), metadata: metadata.clone(), origin: &envelope,
    }.digest();
    let configuration = declared.map(|declared| apply_child_configuration(current, declared)).transpose()?;
    let (message, content, tool_state_update) = InternalReceived {
        inbox_arrival: input.arrival,
        kind, request_id: &input.request_id, title: &input.title, body: &input.body,
        wake: input.requested_wake, origin: &envelope, metadata: metadata.as_ref(),
        principal: principal.as_ref(), received_at: input.received_at, mid_run,
    }.encode(configuration.as_ref())?;
    let update_permissions = user && metadata.as_ref().is_some_and(|fields| {
        matches!(fields["permission_policy"].as_str(), Some("inherit" | "custom"))
            && fields.get("permission_fragment").is_some()
    });
    Ok(PreparedIntakeInput { config: configuration.map(|config| config.full), runtime: None, content, message,
        digest: Some(digest), update_permissions, tool_state_update })
}

/// HK-15: every synchronous hook state this agent has committed, by handler id.
///
/// Read from the committed tool-state view only: the next callback's
/// `state_reads` are answered here and never by a Journal re-read. Only keys
/// that carry the `hook:` prefix are offered, so a look-alike such as `hooked`
/// is excluded by the scan itself.
async fn read_hook_states(
    conn: &mut MySqlConnection, product_id: &str, target: Target<'_>,
) -> Result<BTreeMap<String, Map<String, Value>>, StoreError> {
    // The prefix test compares the leading characters, so the scan does not
    // depend on the column's collation ordering.
    let rows: Vec<(String, String)> = query_as(
        "SELECT `key` COLLATE utf8mb4_0900_ai_ci, value COLLATE utf8mb4_0900_ai_ci
         FROM view_tool_state
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND LEFT(`key`, ?) = ?
         ORDER BY `key`",
    ).bind(product_id).bind(target.session_id).bind(target.agent_id)
        .bind(i64::try_from(HOOK_STATE_PREFIX.len()).map_err(|_| StoreError::InconsistentState)?)
        .bind(HOOK_STATE_PREFIX)
        .fetch_all(conn).await.map_err(backend)?;
    let mut states = BTreeMap::new();
    for (key, value) in rows {
        // The scan is bounded by the prefix, so every key carries it.
        let hook_id = key.strip_prefix(HOOK_STATE_PREFIX).ok_or(StoreError::InconsistentState)?;
        let fields: Map<String, Value> = serde_json::from_str(&value).map_err(|_| StoreError::InconsistentState)?;
        states.insert(hook_id.to_owned(), fields);
    }
    Ok(states)
}

/// HK-15: one adopted answer as its `hook.applied` content, in the registry's
/// declared shape (order 8). A `pass` row is exactly the base fields plus
/// `state`; an `inject` row adds the notice it adopted. `state` is always
/// written, including as an explicit `null` (a clear).
fn hook_applied_content(answer: &HookAppliedDraft, state: &Value) -> String {
    let mut content = Map::new();
    content.insert("hook_id".into(), Value::String(answer.hook_id.clone()));
    content.insert("hook_event".into(), Value::String(answer.hook_event.clone()));
    content.insert("event_id".into(), Value::String(answer.event_id.clone()));
    content.insert("action".into(), Value::String(answer.action.clone()));
    content.insert("boundary_id".into(), Value::String(answer.boundary_id.clone()));
    if let Some(title) = &answer.title {
        content.insert("title".into(), Value::String(title.clone()));
    }
    if let Some(text) = &answer.text {
        content.insert("text".into(), Value::String(text.clone()));
    }
    content.insert("state".into(), state.clone());
    Value::Object(content).to_string()
}

/// HK-15: the answers of this batch that this transaction has yet to commit.
async fn pending_hook_applied(
    conn: &mut MySqlConnection, target: Target<'_>, product_id: &str, run_id: &str, point: &str,
    answers: &[HookAppliedDraft],
) -> Result<Vec<HookAppliedDraft>, StoreError> {
    let mut seen = HashSet::new();
    for answer in answers {
        answer.validate()?;
        if !seen.insert(answer.hook_id.as_str()) {
            return Err(StoreError::RequestConflict);
        }
    }
    let mut pending = Vec::with_capacity(answers.len());
    for answer in answers {
        let source_key = answer.applied_source_key(run_id, point);
        // The Journal trigger registers every `hook.applied` row's source key
        // (V-26), so one identity is the single source of "already committed".
        let (committed,): (bool,) = query_as(concat!(
            "SELECT EXISTS(SELECT 1 FROM run_source_identity j FORCE INDEX (run_source_identity_key)
             WHERE j.product_id=? AND j.session_id=? AND j.agent_id=? AND ",
            super::run_facts::journal_source_matches!(j, "?"), ")",
        )).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(&source_key).bind(&source_key)
            .fetch_one(&mut *conn).await.map_err(backend)?;
        if !committed {
            pending.push(answer.clone());
        }
    }
    Ok(pending)
}

/// Project the timeline cards of an intake and write them in one statement. An intake only makes
/// insert-only cards: `run.started` makes the Run card, `input.received` makes its own card, and
/// a hook notice makes none — none merges into an existing card. The columns, the row order and
/// the per-fact `idx` are exactly what `project_timeline_fact` writes one card at a time, and a
/// duplicate `entry_key` fails the whole statement as it would fail that single insert.
async fn insert_timeline_cards(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    facts: &[IntakeFact],
    rev: u64,
    occurred_at: f64,
    limits: WriteLimits,
) -> Result<(), StoreError> {
    let product_id = &state.product_id;
    let mut cards: Vec<CardWrite> = Vec::with_capacity(facts.len());
    let mut details = Vec::new();
    for fact in facts {
        if let Some(result) = crate::store::observe::input_result::project(fact.kind, fact.source_key.as_deref(), &fact.content)? {
            super::input_result::record(conn, product_id, target.session_id, target.agent_id, sql_sequence(fact.seq)?, result).await?;
        }
        let source = TimelineFact {
            session_id: target.session_id, agent_id: target.agent_id, seq: fact.seq, rev,
            run_id: fact.run_id.as_deref(), step: fact.step, kind: fact.kind, content: &fact.content, occurred_at,
        };
        super::observe::record_review_input(conn, product_id, source).await?;
        if state.parent_agent_id.is_some() && let Some(detail) = SubagentDetail::project(source, None)? {
            details.push(detail);
        }
        intake_cards(source, &mut cards)?;
    }
    record_subagent_details(conn, product_id, target, &details, limits).await?;
    if cards.is_empty() {
        return Ok(());
    }
    let rev = sql_sequence(rev)?;
    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq,
            rev, run_id, step, kind, request_id, payload, ended_at, completed) ",
    );
    statement.push_values(cards.iter(), |mut out, card| {
        out.push_bind(product_id).push_bind(target.session_id)
            .push_bind(target.agent_id)
            .push_bind(card.seq)
            .push_bind(card.idx)
            .push_bind(&card.entry_key)
            .push_bind(card.seq)
            .push_bind(rev)
            .push_bind(card.run_id.as_deref())
            .push_bind(card.step)
            .push_bind(card.kind.name())
            .push_bind(card.request_id.as_deref())
            .push_bind(&card.payload)
            .push_bind(card.ended_at)
            .push_bind(card.completed);
    });
    let inserted = statement.build().execute(conn).await.map_err(backend)?;
    if inserted.rows_affected() != cards.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn next_seq(version: &mut RunVersion) -> Result<u64, StoreError> {
    version.journal_seq = version
        .journal_seq
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    Ok(version.journal_seq)
}

struct IntakeRunStart<'a> {
    waking: &'a InboxInput,
    purpose: RunPurpose,
}

struct IntakeProjection<'a> {
    run_id: Option<&'a str>,
    run_start: Option<IntakeRunStart<'a>>,
    config: Option<&'a str>,
    request_id: Option<&'a str>,
    principal: Option<&'a str>,
    permission_metadata: Option<&'a str>,
    mcp_config_source: Option<NonZeroU64>,
    mcp_config_source_changed: bool,
}

async fn project_intake(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    receipt: &StepIntake,
    input: IntakeProjection<'_>,
    occurred_at: f64,
    previous_head: i64,
) -> Result<(), StoreError> {
    let seq = sql_sequence(receipt.version.journal_seq)?;
    let rev = sql_sequence(receipt.version.revision)?;
    let parent = receipt.parent_revision.as_ref();
    macro_rules! projection {
        ($start:literal, $intent:literal, $join:literal, $advance:literal, $fence:literal) => {
            concat!(
                "UPDATE view_agent AS a ", $join, " SET ", $start,
                "a.config = COALESCE(?, a.config), a.config_seq = ?,
                 a.config_sources = CASE
                    WHEN NOT ? THEN a.config_sources
                    WHEN ? IS NULL THEN JSON_REMOVE(a.config_sources, '$.mcps')
                    ELSE JSON_SET(a.config_sources, '$.mcps', CAST(? AS SIGNED)) END,
                 a.config_request_id = COALESCE(?, a.config_request_id),
                 a.config_occurred_at = CASE WHEN ? THEN ? ELSE a.config_occurred_at END,
                 a.source_principal = COALESCE(?, a.source_principal), a.folded_through = ?,
                 a.metadata = CASE WHEN ? IS NULL THEN a.metadata ELSE JSON_SET(COALESCE(a.metadata, '{}'),
                    '$.permission_policy', JSON_EXTRACT(?, '$.permission_policy'),
                    '$.permission_fragment', JSON_EXTRACT(?, '$.permission_fragment')) END,
                 a.compaction_intent_seq = ", $intent, ",
                 a.context_used = ?, a.agent_rev = ?, a.inbox_rev = ?, a.rev = ?,
                 ", $advance, "
                 WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?
                   AND a.creation_state = 'created' AND ", $fence
            )
        };
    }
    macro_rules! project_sql {
        ($start:literal, $intent:literal) => {
            if parent.is_some() {
                projection!($start, $intent,
                    "JOIN view_agent AS m ON m.product_id = a.product_id AND m.session_id = a.session_id
                         AND m.agent_id = a.parent_agent_id",
                    "m.journal_head = ?, m.rev = ?, a.subagent_change_rev = ?",
                    "m.parent_agent_id IS NULL AND m.creation_state = 'created' AND m.journal_head = ?
                     AND m.agent_id = ? AND m.rev = ?")
            } else {
                projection!($start, $intent, "", "a.journal_head = ?",
                    "a.parent_agent_id IS NULL AND a.journal_head = ?")
            }
        };
    }
    let statement = if let Some(start) = input.run_start {
        // Opening a run resets its compaction intent before applying this batch.
        query(project_sql!(
            "a.status = 'running', a.run_id = ?, a.step = 0, a.environment_notice_step = NULL,
             a.open_model_seq = NULL, a.open_model_outcome = NULL, a.open_tools = NULL, a.tool_sources = NULL,
             a.last_step_end_seq = NULL, a.step_recovery = NULL, a.last_model_transport = NULL, a.last_title = ?,
             a.subagent_result = NULL, a.answer_seq = NULL,
             a.started_at = ?, a.finished_at = NULL, a.last_outcome = NULL, a.last_reason = NULL,
             a.dispatch_run = CASE
                 WHEN JSON_TYPE(JSON_EXTRACT(a.dispatch_run, '$.run_id')) = 'NULL'
                   AND CAST(JSON_UNQUOTE(JSON_EXTRACT(a.dispatch_run, '$.trigger_request_id')) AS BINARY)
                       = CAST(? AS BINARY)
                 THEN JSON_SET(a.dispatch_run,
                     '$.run_id', CAST(? AS CHAR CHARACTER SET utf8mb4), '$.started_at', CAST(? AS DOUBLE))
                 ELSE a.dispatch_run END,
             a.first_round_started_at = CASE WHEN a.parent_agent_id IS NOT NULL
                 THEN COALESCE(a.first_round_started_at, ?) ELSE a.first_round_started_at END,
             a.run_purpose = ?, a.compaction_count = 0, a.reactive_overflow_step = NULL,
             a.reactive_compaction_outcome = NULL, ",
            "?"
        ))
        .bind(input.run_id)
        .bind(&start.waking.title)
        .bind(occurred_at)
        .bind(&start.waking.request_id)
        .bind(input.run_id)
        .bind(occurred_at)
        .bind(occurred_at)
        .bind(start.purpose.as_str())
    } else {
        query(project_sql!("", "COALESCE(?, a.compaction_intent_seq)"))
    };
    let mcp_config_source = input.mcp_config_source.map(|seq| sql_sequence(seq.get())).transpose()?;
    let mut statement = statement
    .bind(input.config)
    .bind(sql_sequence(receipt.config_seq)?)
    .bind(input.mcp_config_source_changed)
    .bind(mcp_config_source)
    .bind(mcp_config_source)
    .bind(input.request_id)
    .bind(input.config.is_some())
    .bind(occurred_at)
    .bind(input.principal)
    .bind(seq)
    .bind(input.permission_metadata)
    .bind(input.permission_metadata)
    .bind(input.permission_metadata)
    .bind(receipt.intent_through.map(sql_sequence).transpose()?)
    .bind(receipt.context_used.map(sql_sequence).transpose()?)
    .bind(rev)
    .bind(rev)
    .bind(rev)
    .bind(seq);
    if let Some(parent) = parent {
        statement = statement.bind(parent.revision).bind(parent.revision);
    }
    statement = statement.bind(target.session_id).bind(target.agent_id).bind(product_id).bind(previous_head);
    if let Some(parent) = parent {
        statement = statement.bind(&parent.agent_id).bind(parent.revision - 1);
    }
    let updated = statement.execute(conn).await.map_err(backend)?;
    if updated.rows_affected() != 1 + u64::from(parent.is_some()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn decode_config(config: &str) -> Result<Map<String, Value>, StoreError> {
    serde_json::from_str(config).map_err(|_| StoreError::InconsistentState)
}

pub(super) async fn read_snapshot_views(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    context_through: Option<u64>,
) -> Result<RunSnapshotViews, StoreError> {
    type SnapshotRow = (i64, i64, Option<i64>, String, Option<String>, Option<String>);
    // Each branch uses its own scope index. Sort context after decoding so the
    // union can return individual payloads without a SQL sort or aggregation.
    let rows: Vec<SnapshotRow> = query_as(
        "SELECT CAST(0 AS SIGNED) AS row_kind, seq AS seq_or_step, idx,
                message AS payload, NULL AS state_key, NULL AS updated_run
         FROM view_context
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND state = 'active'
           AND seq <= ?
         UNION ALL
         SELECT CAST(1 AS SIGNED), updated_step, NULL, value COLLATE utf8mb4_0900_ai_ci,
                `key` COLLATE utf8mb4_0900_ai_ci, updated_run COLLATE utf8mb4_0900_ai_ci
         FROM view_tool_state
         WHERE product_id = ? AND session_id = ? AND agent_id = ?",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(context_through.map(sql_sequence).transpose()?.unwrap_or(i64::MAX))
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    let mut context_rows = Vec::new();
    let mut tool_state = ToolState::new();
    for (kind, seq_or_step, idx, payload, state_key, updated_run) in rows {
        match kind {
            0 => {
                let seq = unsigned(seq_or_step)?;
                if seq == 0 {
                    return Err(StoreError::InconsistentState);
                }
                let idx = unsigned(idx.ok_or(StoreError::InconsistentState)?)?;
                let coordinate = ContextCoordinate { seq, idx };
                let message = Value::Object(decode_config(&payload)?);
                context_rows.push((message["role"] != "summary-info", coordinate, message));
            }
            1 => {
                let key = state_key.ok_or(StoreError::InconsistentState)?;
                let run = updated_run.ok_or(StoreError::InconsistentState)?;
                tool_state.insert(key, decode_entry(&payload, run, seq_or_step)?);
            }
            _ => return Err(StoreError::InconsistentState),
        }
    }
    context_rows.sort_unstable_by_key(|(regular, coordinate, _)| (*regular, *coordinate));
    let (context_coordinates, context) = context_rows.into_iter()
        .map(|(_, coordinate, message)| (coordinate, message))
        .unzip();
    Ok(RunSnapshotViews { context_coordinates, context, tool_state })
}
