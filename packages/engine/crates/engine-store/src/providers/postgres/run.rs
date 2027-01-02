use std::{collections::{BTreeMap, HashSet}, num::NonZeroU64};

use serde_json::{Map, Value, json};
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgConnection, PgRow, Postgres};

use super::{commit::journal_clock_message, database::comparison_now};
use crate::store::start_queue::{Member, ResultIntake, StartRequest};
use crate::store::{config_provenance::ProvenanceCheck, read_batch::{ReadPolicy, ReadQueue}, run::{EmptyStep, StepCheck, StepProbe}};
use crate::store::{
    BoundaryIntake, BoundaryIntakeOutcome, BoundaryMessage, BoundarySnapshot, FailedStartReceipt, HookNotice, HookNoticeState, OpenRunMode, RunOpening, StartBoundary, StartIntake,
    ClaimedRun, ContextCoordinate, InternalInboxKind, LeaseClaim, LeaseToken, OpenedRun, OpenedRunKind,
    RunClaimStore, RunIntakeStore, RunPurpose, RunSnapshot, RunVersion, RunWriteGuard, StepIntake,
    StoreError, SubjectSpan,
    admission::pending_before_next_compaction,
    commit::{
        facts::{StoredFact, snapshot_sequences, step_snapshot},
        projection::{OpenPointers, decode_last_model_transport, stamp_context_message},
    },
    compaction::usage::intake_usage,
    journal::{JOURNAL_FORMAT_VERSION, canonical_object, content_digest},
    run::{HookAppliedDraft, PlainInput, config_delta, has_step_boundary, plain_user_message, prepare_hook_input},
    tool_sources::{
        CatalogueConfig, CatalogueReference, catalogue_references, catalogue_source_after,
        expand_catalogue_references, read_definition_tools,
    },
    tool_state::HOOK_STATE_PREFIX,
    valid_identifier,
};

use super::{
    PostgresProvider,
    compaction::record_compaction_input,
    compaction_state,
    delivery_intake::{InternalFact, InternalInput},
    observe::{TimelineFact, project_timeline_fact},
    parent_revision::{ParentAdvance, raise},
};

#[path = "intake_writes.rs"]
mod intake_writes;
use intake_writes::{ContextWrite as IntakeContext, DeferredIntake, Incoming, IntakeWrite};
use crate::store::intake::{IntakeFact, IntakeRange};

impl RunClaimStore for PostgresProvider {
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
        let (product, session, agent, holder) = (
            product_id.to_owned(), session_id.to_owned(), agent_id.to_owned(), holder.to_owned(),
        );
        self.write(Some(session_id), move |connection| {
            Box::pin(async move { super::lease::claim(connection, &product, &session, &agent, &holder).await })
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
        if ![product_id, session_id, agent_id, proposed_run_id, holder].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let (product, session, agent, run_id, holder) = (
            product_id.to_owned(), session_id.to_owned(), agent_id.to_owned(), proposed_run_id.to_owned(), holder.to_owned(),
        );
        let deadline = self.write_deadline()?;
        let request = StartRequest {
            product_id: product.clone(), session_id: session.clone(), agent_id: agent.clone(),
            proposed_run_id: run_id.clone(), holder: holder.clone(), prepare_boundary, guard: guard.clone(),
        };
        if let Some(ticket) = self.starts.enqueue(request)
            && let Some(opened) = Box::pin(self.write_group(ticket, deadline, |conn, members| {
                Box::pin(start_batch::open_group(conn, members))
            })).await?
        {
            return Ok(opened);
        }
        // This caller now runs its own single-session transaction. It is the leader
        // of a single-member batch, whether it queued alone or its group released it.
                crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Start);
        let checkout = self.checkout_write(deadline).await?;
        self.write_on_checkout(&[session_id], checkout, deadline, move |connection| Box::pin(async move {
            guard.check()?;
            let grant = match super::lease::claim(connection, &product, &session, &agent, &holder).await? {
                LeaseClaim::Granted(grant) => grant,
                LeaseClaim::Busy => return Ok(ClaimedRun::Busy),
                // No lease was written; nothing to open and nothing to release.
                LeaseClaim::ProductMismatch => return Ok(ClaimedRun::ProductMismatch),
            };
            let claim = Claim { session_id: session, agent_id: agent, run_id, lease: grant.token.clone() };
            let mode = if prepare_boundary { OpenRunMode::PrepareBoundary } else { OpenRunMode::Direct };
            open_run(connection, &claim, &mode, &guard).await?.into_claim(grant)
        })).await
    }
}

#[path = "start_batch.rs"]
mod start_batch;

impl RunIntakeStore for PostgresProvider {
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
        // Reached directly by the batched start path, beside `open_run`'s own guard.
        crate::store::run::validate_run_identity(session_id, agent_id, proposed_run_id)?;
        let claim = Claim::new(session_id, agent_id, proposed_run_id, token);
        self.write(Some(session_id), move |connection| {
            Box::pin(async move { open_run(connection, &claim, &mode, &guard).await })
        })
        .await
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
        // Reached directly by callers that hold a guard, beside `intake_step`'s own.
        crate::store::run::validate_run_identity(session_id, agent_id, run_id)?;
        Ok(self.intake_step_inner(session_id, agent_id, run_id, token, guard, None).await?.0)
    }

    /// The ordinary boundary read and, asked for it, the notice source of the
    /// main Agent's declared configuration from the **same probe**. The probe
    /// is one statement whether or not the boundary is empty, so a non-empty
    /// boundary costs exactly what it cost before; an empty one answers the
    /// source that used to be a second read. The source is `None` unless the
    /// probe proved the boundary empty and the configuration carries an
    /// enabled product of the accepted generations.
    async fn intake_step_for_notice_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        product_id: &str,
        config_seq: u64,
    ) -> Result<(StepIntake, Option<crate::store::ConfigProvenance>), StoreError> {
        if !valid_identifier(product_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let config_seq = i64::try_from(config_seq).map_err(|_| StoreError::InconsistentState)?;
        self.intake_step_inner(
            session_id, agent_id, run_id, token, RunWriteGuard::unrestricted(), Some((product_id, config_seq)),
        ).await
    }

    async fn peek_step_boundary_guarded(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken, step: u64,
    ) -> Result<BoundarySnapshot, StoreError> {
        self.peek_step_boundary_with_states_guarded(session_id, agent_id, run_id, token, step, None).await
    }

    async fn peek_step_boundary_with_states_guarded(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken, step: u64,
        hook_states: Option<BTreeMap<String, Map<String, Value>>>,
    ) -> Result<BoundarySnapshot, StoreError> {
        let claim = Claim::new(session_id, agent_id, run_id, token);
        self.read_snapshot(move |conn| Box::pin(async move {
            let target = claim.target();
            let state = claimed_agent(conn, target, &claim.lease, ConfigRead::Always, false).await?;
            require_boundary(&state, &claim.run_id, step)?;
            let inputs = read_inputs_matching(conn, target, &state.product_id, false, false).await?;
            let compacted = query_scalar::<_, bool>(
                "SELECT compaction_seq > input_seq FROM hook_boundary_position
                 WHERE product_id=$1 AND session_id=$2 AND agent_id=$3",
            ).bind(&state.product_id).bind(target.session_id).bind(target.agent_id)
                .fetch_optional(&mut *conn).await.map_err(StoreError::backend)?.unwrap_or(false);
            let seen_sources = query_scalar::<_, String>(
                "SELECT source_key FROM run_source_identity WHERE session_id=$1 AND agent_id=$2
                 AND run_id=$3 AND step=$4 AND product_id=$5 AND kind IN ('input.received', 'hook.applied')",
            ).bind(target.session_id).bind(target.agent_id).bind(&claim.run_id)
                .bind(i64::try_from(step).map_err(|_| StoreError::InconsistentState)?).bind(&state.product_id)
                .fetch_all(&mut *conn).await.map_err(StoreError::backend)?.into_iter().collect();
            let prepared = prepare_inputs(&inputs, &claim.run_id, &state, &RunWriteGuard::unrestricted(), false)?;
            let hook_states = match hook_states {
                Some(states) => states,
                None => read_hook_states(conn, &state.product_id, target).await?,
            };
            Ok(BoundarySnapshot { pending: boundary_messages(&inputs, &prepared)?, seen_sources, compacted,
                hook_states })
        })).await
    }

    async fn intake_frozen_step_guarded(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
        step: u64, frozen: BoundaryIntake, guard: RunWriteGuard,
    ) -> Result<BoundaryIntakeOutcome, StoreError> {
        let claim = Claim::new(session_id, agent_id, run_id, token);
        let masks = self.masks.clone();
        self.write(Some(session_id), move |conn| Box::pin(async move {
            let masks = masks.clone();
            let target = claim.target();
            let state = lock_agent(conn, target, &claim.lease, ConfigRead::Always).await?;
            require_boundary(&state, &claim.run_id, step)?;
            let mut inputs = read_inputs(conn, target, &state.product_id).await?;
            frozen.retain_frozen(&mut inputs, |input| input.arrival)?;
            guard.check()?;
            if let Some(failure) = frozen.failure(
                &state.product_id, target.session_id, target.agent_id, &claim.run_id,
                &claim.lease, state.version,
            )? {
                // A failed-start batch projects no model-output card.
                let committed = super::commit::commit_run_advancing(
                    conn, failure, guard, None, ParentAdvance::First, &masks,
                ).await?;
                return Ok(BoundaryIntakeOutcome::Failed(committed));
            }
            append_hook_inputs(conn, target, &state.product_id, &claim.run_id, &mut inputs, &frozen).await?;
            let point = format!("step:{step}");
            let receipt = intake(conn, target, &claim.run_id, &state, &inputs, None, &guard,
                Some((frozen.applied.as_slice(), point.as_str()))).await?;
            require_valid_lease(conn, target, &claim.lease).await?;
            Ok(BoundaryIntakeOutcome::Read(receipt))
        })).await
    }

    async fn hook_notice_state_guarded(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
    ) -> Result<HookNoticeState, StoreError> {
        let claim = Claim::new(session_id, agent_id, run_id, token);
        self.read_snapshot(move |connection| {
            Box::pin(async move {
                let target = claim.target();
                let product_id = current_lease_product(connection, target, &claim.lease).await?
                    .ok_or(StoreError::LeaseDenied)?;
                super::internal_inbox::require_product_unarchived(connection, &product_id, target.session_id).await?;
                let pending: HashSet<String> = query_scalar(
                    "SELECT source_key FROM inbox WHERE session_id=$1 AND agent_id=$2 AND source_key IS NOT NULL AND product_id=$3",
                ).bind(target.session_id).bind(target.agent_id).bind(&product_id)
                    .fetch_all(&mut *connection).await.map_err(StoreError::backend)?
                    .into_iter().collect();
                let committed: HashSet<String> = query_scalar(
                    "SELECT source_key FROM run_source_identity WHERE session_id=$1 AND agent_id=$2
                     AND run_id=$3 AND kind IN ('input.received', 'hook.applied') AND product_id=$4",
                ).bind(target.session_id).bind(target.agent_id).bind(&claim.run_id).bind(&product_id)
                    .fetch_all(&mut *connection).await.map_err(StoreError::backend)?
                    .into_iter().collect();
                Ok(HookNoticeState { pending, committed })
            })
        }).await
    }

    async fn write_hook_notice_with_state_guarded(
        &self, session_id: &str, agent_id: &str, notice: &HookNotice<'_>, token: &LeaseToken,
        rows: &[crate::store::RunCommitRow],
    ) -> Result<(bool, Option<crate::store::RunCommitOutcome>), StoreError> {
        let (run_id, source_key, title, body) = (
            notice.run_id.to_owned(), notice.source_key.to_owned(),
            notice.title.as_bytes().to_vec(), notice.body.as_bytes().to_vec(),
        );
        let claim = Claim::new(session_id, agent_id, notice.run_id, token);
        let rows = rows.to_vec();
        self.write(Some(session_id), move |conn| Box::pin(async move {
            let target = claim.target();
            let state = lock_agent(conn, target, &claim.lease, ConfigRead::Never).await?;
            state.require_active(&run_id)?;
            let written = query_scalar::<_, i64>(
                "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, hook_run_id, product_id)
                 SELECT $1, $2, $3, 'system_notice', $4, $5, false, '{}', $3, '{}', $6, $7
                 WHERE NOT EXISTS (SELECT 1 FROM run_source_identity
                     WHERE session_id=$1 AND agent_id=$2 AND source_key=$3 AND product_id=$7)
                 ON CONFLICT(product_id, session_id, agent_id, source_key) DO NOTHING RETURNING arrival",
            ).bind(target.session_id).bind(target.agent_id).bind(&source_key)
                .bind(title).bind(body).bind(&run_id).bind(&state.product_id)
                .fetch_optional(&mut *conn).await.map_err(StoreError::backend)?.is_some();
            let applied = if written {
                match crate::store::run::prepare_stop_applied(crate::store::RunCommit {
                    product_id: &state.product_id, session_id: target.session_id, agent_id: target.agent_id,
                    run_id: &run_id, lease: &claim.lease, expected: state.version, rows: &rows,
                })? {
                    // A hook-notice batch writes state rows, not model output.
                    Some(request) => Some(super::commit::commit_run(
                        conn, request, RunWriteGuard::unrestricted(), None, &Default::default(),
                    ).await?),
                    None => None,
                }
            } else { None };
            require_valid_lease(conn, target, &claim.lease).await?;
            Ok((written, applied))
        })).await
    }

    async fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        // A required trait entry with no common wrapper: it carries the guard itself.
        crate::store::run::validate_run_identity(session_id, agent_id, run_id)?;
        let claim = Claim::new(session_id, agent_id, run_id, token);
        self.read_snapshot(move |connection| {
            Box::pin(async move { read_claimed_snapshot(connection, &claim).await })
        })
        .await
    }

    /// The same repeatable-read, read-only transaction and the same claim and
    /// lease checks as a Run snapshot read; the subject's position and its rows
    /// after `known` come from that one snapshot.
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
        // A required trait entry with no common wrapper: it carries the guard itself.
        crate::store::run::validate_run_identity(session_id, agent_id, run_id)?;
        let claim = Claim::new(session_id, agent_id, run_id, token);
        let product_id = product_id.to_owned();
        self.read_snapshot(move |connection| {
            Box::pin(async move { read_claimed_span(connection, &product_id, &claim, known).await })
        })
        .await
    }
}

impl PostgresProvider {
    /// One boundary read. `notice` asks the same probe to answer the notice
    /// source of one main Agent configuration; `None` asks only for the proof.
    /// The probe is one statement either way, and a non-empty boundary takes
    /// the same locked read it always did.
    async fn intake_step_inner(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
        notice: Option<(&str, i64)>,
    ) -> Result<(StepIntake, Option<crate::store::ConfigProvenance>), StoreError> {
        let claim = Claim::new(session_id, agent_id, run_id, token);
        let deadline = self.write_deadline()?;
        let check = StepCheck::new(session_id, agent_id, run_id, token);
        let check = match notice {
            Some((product, config_seq)) => check.with_notice(product, config_seq),
            None => check,
        };
        let provider = self.clone();
        let execute = move |checks| async move {
            provider.read(move |conn| Box::pin(probe_steps(conn, checks))).await
        };
        let bounded = check.bounded();
        // A probe asked for the notice source is one caller's point read: it
        // is never merged into a batch, so every row it returns is its own.
        let proof = if bounded && notice.is_none() {
            let policy = ReadPolicy::execution(StepCheck::session);
            self.within_write(deadline, self.step_reads.read(check, policy, execute)).await?
        } else {
            self.within_write(deadline, execute(vec![check])).await?.pop().ok_or(StoreError::InconsistentState)?
        };
        match proof {
            StepProbe::Empty(empty) => {
                if let Some(receipt) = empty.confirm(&guard)? { return Ok((receipt, None)); }
            }
            StepProbe::EmptyWithNotice(empty, source) => {
                // An expired proof authorizes nothing, the source included.
                if let Some(receipt) = empty.confirm(&guard)? { return Ok((receipt, source)); }
            }
            StepProbe::Result(product_id) if bounded => {
                let request = ResultIntake {
                    product_id, session_id: session_id.into(), agent_id: agent_id.into(),
                    run_id: run_id.into(), token: token.clone(), guard: guard.clone(),
                };
                // A probe asked for the notice source ran as a point read on this
                // very task. Say so before joining the group: a caller that
                // then waits for the group's driver ran SQL, so it is not a
                // peer. The caller declares; the queue never infers from phases.
                let mut ticket = self.results.coalesce(request);
                if notice.is_some() && let Some(ticket) = ticket.as_mut() {
                    ticket.ran_own_sql();
                }
                if let Some(ticket) = ticket
                    && let Some(receipt) = Box::pin(self.write_group(ticket, deadline, |conn, members| {
                        Box::pin(start_batch::consume_results(conn, members))
                    })).await?
                {
                    return Ok((receipt, None));
                }
            }
            _ => {}
        }
        // Missing, non-empty or expired: reread all facts under the session
        // lock. Both the probe and the write consume the original deadline.
        // This caller now runs its own single-session transaction. It is the leader
        // of a single-member batch, whether it queued alone or its group released it.
        crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Start);
        let checkout = self.checkout_write(deadline).await?;
        let receipt = self.write_on_checkout(&[session_id], checkout, deadline, move |connection| {
            Box::pin(async move {
                let target = claim.target();
                let state =
                    lock_agent(connection, target, &claim.lease, ConfigRead::PendingInput)
                        .await?;
                state.require_active(&claim.run_id)?;
                if state.open_model_seq.is_some() {
                    return Err(StoreError::RequestConflict);
                }
                let inputs = read_inputs(connection, target, &state.product_id).await?;
                let receipt = intake(
                    connection,
                    target,
                    &claim.run_id,
                    &state,
                    &inputs,
                    None,
                    &guard,
                    None,
                )
                .await?;
                require_valid_lease(connection, target, &claim.lease).await?;
                Ok(receipt)
            })
        }).await?;
        // The locked read answered no notice source: the boundary was not empty.
        Ok((receipt, None))
    }
}

struct Claim {
    session_id: String,
    agent_id: String,
    run_id: String,
    lease: LeaseToken,
}

impl Claim {
    /// The identifiers are checked once, by the trait's default wrapper in
    /// front of every Run-path entry (`store::run::validate_run_identity`);
    /// this constructor only owns them. `claim_run_with_boundary` and the
    /// batched start paths name their own identifiers and check them there.
    fn new(session_id: &str, agent_id: &str, run_id: &str, lease: &LeaseToken) -> Self {
        Self {
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
            run_id: run_id.to_owned(),
            lease: lease.clone(),
        }
    }

    fn target(&self) -> Target<'_> {
        Target {
            session_id: &self.session_id,
            agent_id: &self.agent_id,
        }
    }
}

pub(super) type StepReads = ReadQueue<StepCheck, StepProbe>;

fn proof_replace(slot: &mut Option<StepProbe>, proof: StepProbe) -> bool {
    slot.replace(proof).is_some()
}

async fn probe_steps(
    connection: &mut PgConnection, checks: Vec<StepCheck>,
) -> Result<Vec<StepProbe>, StoreError> {
    // One statement snapshot is the boundary for all callers. Joining on the
    // exact token determines the owning product even for repeated local IDs.
    let started = std::time::Instant::now();
    // The notice source rides in the same statement for the callers that
    // asked for it. The `LEFT JOIN` never decides whether a row is returned:
    // a disabled or recovered product leaves the proof intact and answers no
    // source, exactly as a separate provenance read would.
    let rows: Vec<(i64, i64, i64, i64, Option<i64>, f64, Option<String>, Option<String>, Option<String>, Option<i64>, Option<i64>)> = query_as(concat!(
        "SELECT wanted.slot, a.rev, a.folded_through, a.config_seq, a.context_used,
                l.expires_at - ", comparison_now!(), ",
                CASE WHEN a.parent_agent_id IS NULL THEN a.product_id END,
                (SELECT i.kind FROM inbox i WHERE i.session_id=a.session_id AND i.agent_id=a.agent_id
                  AND i.product_id=a.product_id AND (i.kind IN ('user_message','subagent_message','subagent_result','background_process')
                    OR (i.kind='system_notice' AND i.hook_run_id=a.run_id)) LIMIT 1),
                a.source_principal, p.product_auth_version, p.product_key_version
         FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) WITH ORDINALITY
              AS wanted(sid, aid, run, credential, slot)
         JOIN lease l ON l.session_id=wanted.sid AND l.agent_id=wanted.aid AND l.token=wanted.credential
         JOIN view_agent a ON a.product_id=l.product_id AND a.session_id=l.session_id
              AND a.agent_id=l.agent_id AND a.run_id=wanted.run
         LEFT JOIN products p ON p.id = a.product_id AND p.status = 'enabled'
         WHERE a.creation_state='created' AND a.status='running'
           AND a.open_model_seq IS NULL AND a.step >= 0 AND a.rev >= 0
           AND a.config_seq BETWEEN 0 AND a.folded_through
           AND (a.config_seq > 0 OR a.config IS NULL)
           AND (a.last_step_end_seq IS NULL OR a.last_step_end_seq BETWEEN 1 AND a.folded_through)
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id=a.session_id AND b.product_id=a.product_id)"
    ))
    .bind(checks.iter().map(|c| c.0.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.1.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.2.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.3.as_str()).collect::<Vec<_>>())
    .fetch_all(connection).await.map_err(super::database::query_error)?;
    let mut proofs: Vec<_> = checks.iter().map(|_| None).collect();
    let mut notices: Vec<_> = checks.iter().map(|_| None).collect();
    for (slot, rev, head, config, used, remaining, product, kind, source, auth, key) in rows {
        let index = usize::try_from(slot).ok().and_then(|n| n.checked_sub(1))
            .and_then(|i| proofs.get_mut(i).map(|_| i)).ok_or(StoreError::InconsistentState)?;
        if proof_replace(&mut proofs[index], StepProbe::classify(EmptyStep((rev, head, config, used, remaining), started), product, kind)) {
            return Err(StoreError::InconsistentState);
        }
        // Only a caller that named a configuration gets a source, and only
        // for exactly that configuration of a main Agent.
        if let Some((wanted_product, wanted_config)) = &checks[index].4 {
            let answered = (config == *wanted_config).then(|| {
                ProvenanceCheck::verify(wanted_product, source, auth, key)
            }).flatten();
            notices[index] = Some(answered);
        }
    }
    Ok(proofs.into_iter().zip(notices).map(|(proof, notice)| match (proof, notice) {
        (Some(StepProbe::Empty(empty)), Some(source)) => StepProbe::EmptyWithNotice(empty, source),
        (proof, _) => proof.unwrap_or(StepProbe::LockedRead(None)),
    }).collect())
}


#[derive(Clone, Copy)]
pub(super) struct Target<'a> {
    pub(super) session_id: &'a str,
    pub(super) agent_id: &'a str,
}

#[derive(Clone, Copy)]
pub(super) enum ConfigRead {
    Never,
    PendingInput,
    Always,
    CheckManualCompaction,
}

pub(super) struct AgentState {
    pub(super) product_id: String,
    status: String,
    pub(super) run_id: Option<String>,
    pub(super) parent_agent_id: Option<String>,
    last_outcome: Option<String>,
    pub(super) step: u64,
    pub(super) environment_notice_step: Option<u64>,
    pub(super) version: RunVersion,
    /// The session's allocation position, read from the main agent's row in the
    /// same statement as this subject. `version.journal_seq` stays this
    /// subject's own committed upper bound; new rows are numbered from here.
    pub(super) journal_head: u64,
    pub(super) config_seq: u64,
    pub(super) mcp_config_source: Option<NonZeroU64>,
    pub(super) config: Option<String>,
    pub(super) context_used: Option<u64>,
    pub(super) model_metrics: Option<String>,
    pub(super) open_model_seq: Option<u64>,
    pub(super) has_pending_blocks: bool,
    pub(super) pending_manual_compaction: bool,
    open_model_outcome: Option<String>,
    open_tools: Option<String>,
    last_model_transport: Option<String>,
    pub(super) last_step_end_seq: Option<u64>,
    /// The held credential's remaining seconds as the guard statement read
    /// them. Set only by `claimed_agent`; every other constructor leaves none.
    pub(super) lease_remaining_seconds: Option<f64>,
}

impl AgentState {
    /// The shared active-Run guard (`store::run::require_active_run`).
    pub(super) fn require_active(&self, run_id: &str) -> Result<(), StoreError> {
        crate::store::run::require_active_run(&self.status, self.run_id.as_deref(), run_id)
    }

    pub(super) fn open_pointers(&self) -> Result<Option<OpenPointers>, StoreError> {
        crate::store::run::decode_open_pointers(
            self.open_model_seq,
            self.open_model_outcome.as_deref(),
            self.open_tools.as_deref(),
            self.step,
            self.version.journal_seq,
        )
    }

    fn read_config(&self) -> Result<Option<Map<String, Value>>, StoreError> {
        let config = self.config.as_deref().map(decode_config).transpose()?;
        if config.is_some() != (self.config_seq != 0) {
            return Err(StoreError::InconsistentState);
        }
        Ok(config)
    }
}

/// The session advisory lock was acquired by `write`. This statement locks the
/// lease, evaluates the statement's clock after acquiring it, then locks the agent.
/// An archived or unclaimed agent never reaches the view or inbox reads.
pub(super) async fn lock_agent(
    connection: &mut PgConnection,
    target: Target<'_>,
    token: &LeaseToken,
    config: ConfigRead,
) -> Result<AgentState, StoreError> {
    claimed_agent(connection, target, token, config, true).await
}

async fn claimed_agent(
    connection: &mut PgConnection,
    target: Target<'_>,
    token: &LeaseToken,
    config: ConfigRead,
    locking: bool,
) -> Result<AgentState, StoreError> {
    let mode = match config {
        ConfigRead::Never => 0_i32,
        ConfigRead::PendingInput => 1,
        ConfigRead::Always => 2,
        ConfigRead::CheckManualCompaction => 3,
    };
    // In write mode the session lock serializes admission with the final batch (CP-13).
    macro_rules! claimed_agent_sql {
        ($lease_lock:literal, $agent_lock:literal) => { concat!("WITH held AS MATERIALIZED (
             SELECT product_id, expires_at FROM lease
             WHERE session_id = $1 AND agent_id = $2 AND token = $3", $lease_lock, "
         ), archive AS MATERIALIZED (
             SELECT EXISTS (SELECT 1 FROM archive_block
                            WHERE session_id = $1 AND product_id = (SELECT product_id FROM held)) AS archived
         ), fence AS MATERIALIZED (
             SELECT COALESCE((SELECT expires_at FROM held) >
                 ", comparison_now!(), ", false) AS valid
         ), agent AS MATERIALIZED (
             SELECT a.product_id, a.status, a.run_id, a.step, a.rev, a.folded_through, a.config_seq, a.context_used, a.model_metrics,
                    (a.config_sources ->> 'mcps')::bigint AS mcp_config_source,
                    a.open_model_seq, a.open_model_outcome, a.open_tools, a.last_step_end_seq,
                    a.environment_notice_step,
                    a.parent_agent_id, a.last_outcome, a.blocks IS NOT NULL AS has_pending_blocks,
                    CASE WHEN $4 = 2 AND a.status = 'running' THEN a.last_model_transport END AS last_model_transport,
                    CASE WHEN $4 = 2 OR ($4 = 1 AND EXISTS (
                        SELECT 1 FROM inbox WHERE session_id = $1 AND agent_id = $2
                          AND product_id = a.product_id AND kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
                    )) THEN a.config END AS config,
                    CASE WHEN $4 = 3 THEN a.compaction_intent_seq IS NOT NULL OR EXISTS (
                        SELECT 1 FROM inbox WHERE session_id = $1 AND agent_id = $2
                          AND product_id = a.product_id AND kind = 'user_message' AND compaction_intent
                    ) ELSE false END AS pending_manual_compaction,
                    -- The session allocation position lives on the main row; a
                    -- subject that is itself the main row reads its own value.
                    COALESCE(main.journal_head, a.journal_head) AS journal_head
             FROM view_agent AS a
             LEFT JOIN view_agent AS main ON main.session_id = a.session_id
                  AND main.product_id = a.product_id
                  AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
             WHERE a.session_id = $1 AND a.agent_id = $2 AND a.creation_state = 'created'
                 AND a.product_id = (SELECT product_id FROM held)
                 AND (SELECT valid FROM fence)", $agent_lock, "
         )
         SELECT archive.archived, fence.valid, agent.*,
                (SELECT expires_at FROM held) - ", comparison_now!(), " AS lease_remaining
         FROM archive CROSS JOIN fence
         LEFT JOIN agent ON true") };
    }
    let sql = if locking {
        claimed_agent_sql!(" FOR NO KEY UPDATE", " FOR NO KEY UPDATE OF a")
    } else {
        claimed_agent_sql!("", "")
    };
    let row = query(sql).bind(target.session_id).bind(target.agent_id).bind(&token.0).bind(mode)
        .fetch_one(connection).await.map_err(StoreError::backend)?;
    if row
        .try_get::<bool, _>("archived")
        .map_err(StoreError::backend)?
    {
        return Err(StoreError::SessionArchived);
    }
    if !row
        .try_get::<bool, _>("valid")
        .map_err(StoreError::backend)?
    {
        return Err(StoreError::LeaseDenied);
    }
    let mut state = agent_state(&row)?;
    // The guard's own statement read the held credential's deadline; the
    // remaining seconds it implies are a commit receipt's execution-right
    // sample. `None` when no lease row matched (the fence already failed).
    state.lease_remaining_seconds = row.try_get("lease_remaining").map_err(StoreError::backend)?;
    state.pending_manual_compaction = row.try_get("pending_manual_compaction").map_err(StoreError::backend)?;
    state.mcp_config_source = row.try_get::<Option<i64>, _>("mcp_config_source").map_err(StoreError::backend)?
        .map(|value| {
            NonZeroU64::new(unsigned(value)?).filter(|seq| seq.get() <= state.config_seq)
                .ok_or(StoreError::InconsistentState)
        }).transpose()?;
    Ok(state)
}

pub(super) fn agent_state(row: &PgRow) -> Result<AgentState, StoreError> {
    let status: Option<String> = row.try_get("status").map_err(StoreError::backend)?;
    let status = status.ok_or(StoreError::AgentNotFound)?;
    let seq = |column| unsigned(row.try_get::<i64, _>(column).map_err(StoreError::backend)?);
    let optional = |column| {
        optional_unsigned(
            row.try_get::<Option<i64>, _>(column)
                .map_err(StoreError::backend)?,
        )
    };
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
        product_id: row.try_get("product_id").map_err(StoreError::backend)?,
        status,
        run_id: row.try_get("run_id").map_err(StoreError::backend)?,
        parent_agent_id: row
            .try_get("parent_agent_id")
            .map_err(StoreError::backend)?,
        last_outcome: row.try_get("last_outcome").map_err(StoreError::backend)?,
        step: seq("step")?,
        environment_notice_step: optional("environment_notice_step")?,
        version: RunVersion {
            revision: seq("rev")?,
            journal_seq,
        },
        journal_head: seq("journal_head")?,
        config_seq,
        mcp_config_source: None,
        config: row.try_get("config").map_err(StoreError::backend)?,
        context_used: optional("context_used")?,
        model_metrics: row.try_get("model_metrics").map_err(StoreError::backend)?,
        open_model_seq,
        has_pending_blocks: row
            .try_get("has_pending_blocks")
            .map_err(StoreError::backend)?,
        pending_manual_compaction: false,
        open_model_outcome: row
            .try_get("open_model_outcome")
            .map_err(StoreError::backend)?,
        open_tools: row.try_get("open_tools").map_err(StoreError::backend)?,
        last_model_transport: row
            .try_get("last_model_transport")
            .map_err(StoreError::backend)?,
        last_step_end_seq,
        lease_remaining_seconds: None,
    })
}

pub(super) async fn require_valid_lease(
    connection: &mut PgConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    let current: bool = query_scalar(
        concat!("SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = $1 AND agent_id = $2 AND token = $3
           AND expires_at > ", comparison_now!(), ")"),
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_one(connection)
    .await
    .map_err(StoreError::backend)?;
    if current {
        Ok(())
    } else {
        Err(StoreError::LeaseDenied)
    }
}

pub(super) async fn release_valid_lease(
    connection: &mut PgConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    let result = query(
        concat!("DELETE FROM lease WHERE session_id = $1 AND agent_id = $2 AND token = $3
           AND expires_at > ", comparison_now!(), ""),
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .execute(connection)
    .await
    .map_err(StoreError::backend)?;
    if result.rows_affected() == 1 {
        Ok(())
    } else {
        Err(StoreError::LeaseDenied)
    }
}

/// Delete the live credential and return the seconds it still had. The row is
/// locked in one materialized CTE; the clock is read in a CTE that depends on
/// that lock, so it runs after the lock is held even when this transaction
/// already held the row (L-04). Zero rows means the credential is gone or
/// already expired.
pub(super) async fn delete_live_lease(
    connection: &mut PgConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<f64, StoreError> {
    let remaining: Option<f64> = query_scalar(concat!(
        "WITH held AS MATERIALIZED (
            SELECT expires_at FROM lease
            WHERE session_id = $1 AND agent_id = $2 AND token = $3
            FOR NO KEY UPDATE
         ), clock AS MATERIALIZED (
            SELECT ", comparison_now!(), " AS now
            FROM (SELECT 1) AS tick
            LEFT JOIN held ON true
            LIMIT 1
         ), live AS MATERIALIZED (
            SELECT GREATEST(held.expires_at - clock.now, 0) AS remaining
            FROM held CROSS JOIN clock
            WHERE held.expires_at > clock.now
         )
         DELETE FROM lease AS l USING live
         WHERE l.session_id = $1 AND l.agent_id = $2 AND l.token = $3
         RETURNING (SELECT remaining FROM live)",
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::backend)?;
    remaining
        .filter(|remaining| remaining.is_finite() && *remaining >= 0.0)
        .ok_or(StoreError::LeaseDenied)
}

async fn open_run(
    connection: &mut PgConnection,
    claim: &Claim,
    mode: &OpenRunMode,
    guard: &RunWriteGuard,
) -> Result<RunOpening, StoreError> {
    let target = claim.target();
    let state = lock_agent(connection, target, &claim.lease, ConfigRead::Always).await?;
    if state.status == "running" {
        if matches!(mode, OpenRunMode::Frozen(_)) {
            return Err(StoreError::RequestConflict);
        }
        if state.has_pending_blocks {
            guard.check()?;
            release_valid_lease(connection, target, &claim.lease).await?;
            return Ok(RunOpening::Opened(None));
        }
        let run_id = state
            .run_id
            .as_deref()
            .ok_or(StoreError::InconsistentState)?;
        let snapshot = read_active_snapshot(connection, target, &state, run_id).await?;
        let wall_sampled_at = tokio::time::Instant::now();
        require_valid_lease(connection, target, &claim.lease).await?;
        guard.check()?;
        return Ok(RunOpening::Opened(Some(OpenedRun {
            kind: OpenedRunKind::Resumed,
            start_transition: None,
            run_id: run_id.to_owned(),
            is_main: state.parent_agent_id.is_none(),
            snapshot,
            wall_sampled_at,
        })));
    }
    if state.status != "idle" {
        return Err(StoreError::InconsistentState);
    }
    if state.parent_agent_id.is_some() && state.version.journal_seq <= 1 {
        return Err(StoreError::AgentNotFound);
    }
    if state.journal_head < state.version.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    let mut inputs = read_inputs(connection, target, &state.product_id).await?;
    if let OpenRunMode::Frozen(StartIntake { boundary: frozen, .. }) = mode {
        frozen.retain_frozen(&mut inputs, |input| input.arrival)?;
    }
    // A next-generation input the resolver refuses can never wake a Run. It is
    // retired by the same transaction that reads the batch, so a refusal beside
    // a valid input does not block it, and a batch of only refusals leaves the
    // agent idle.
    let mut prepared = prepare_inputs(&inputs, &claim.run_id, &state, guard, false)?;
    let trigger = inputs.iter().zip(&prepared).position(|(input, result)| {
        let selected = match mode {
            OpenRunMode::Frozen(StartIntake { trigger_arrival, .. }) => input.arrival == *trigger_arrival,
            _ => true,
        };
        selected && input.wake && !input.is_config_update() && result.is_ok()
            && (input.kind == InternalInboxKind::UserMessage
                || state.last_outcome.as_deref().is_none_or(|outcome| outcome == "completed"))
    });
    let Some(trigger) = trigger else {
        guard.check()?;
        // The one content a Run-less open may commit is a refusal: recording
        // it is how the input leaves the inbox, and it neither starts nor
        // resumes anything (IB-06). Only this credential is released.
        let changed_config = inputs.iter().any(InboxInput::is_config_update);
        let (inputs, prepared): (Vec<_>, Vec<_>) = inputs.into_iter().zip(prepared)
            .filter(|(input, result)| input.is_config_update() || result.is_err())
            .unzip();
        let receipt = write_intake(connection, target, None, &state, &inputs, prepared, None, guard, None, None).await?;
        release_valid_lease(connection, target, &claim.lease).await?;
        return Ok(if changed_config { RunOpening::IdleIntake(receipt.into()) } else { RunOpening::Opened(None) });
    };
    if matches!(mode, OpenRunMode::PrepareBoundary) {
        let waking = &inputs[trigger];
        let base = if waking.origin.is_some() || waking.kind != InternalInboxKind::UserMessage {
            state.read_config()?
        } else {
            None
        };
        let config = if waking.is_patch() || waking.uses_inherited_config() {
            let trigger_config = prepared[..=trigger].iter().rev()
                .filter_map(|result| result.as_ref().ok()).find_map(|input| input.config.as_ref());
            let current = state.read_config()?;
            runtime_config(trigger_config.or(current.as_ref()))?
        } else {
            start_hook_config(waking, state.parent_agent_id.as_deref(), base.as_ref(), guard)?
        };
        if let Some(config) = config.filter(has_step_boundary) {
            let used: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM run_identity
                                WHERE product_id = $1 AND session_id = $2 AND run_id = $3)",
            )
            .bind(&state.product_id)
            .bind(target.session_id)
            .bind(&claim.run_id)
            .fetch_one(&mut *connection)
            .await
            .map_err(StoreError::backend)?;
            if used {
                return Err(StoreError::RequestConflict);
            }
            require_valid_lease(connection, target, &claim.lease).await?;
            guard.check()?;
            // HK-15: the execution-start callback reads back the states an
            // earlier Run of this agent committed, from the view.
            let hook_states = read_hook_states(connection, &state.product_id, target).await?;
            return Ok(RunOpening::Boundary(Box::new(StartBoundary {
                trigger_arrival: waking.arrival, is_main: state.parent_agent_id.is_none(), config,
                snapshot: BoundarySnapshot { pending: boundary_messages(&inputs, &prepared)?, compacted: false, seen_sources: HashSet::new(), hook_states },
            })));
        }
    }
    if let OpenRunMode::Frozen(StartIntake { boundary: frozen, .. }) = mode {
        guard.check()?;
        let original_count = inputs.len();
        append_hook_inputs(connection, target, &state.product_id, &claim.run_id, &mut inputs, frozen).await?;
        for input in &inputs[original_count..] {
            prepared.push(Ok(input.prepare(&claim.run_id, state.parent_agent_id.as_deref(), None, None, guard, false)?));
        }
    }
    // HK-15: a frozen start carries the adopted answers of its execution-start
    // callback, committed after the Run's own inputs under the `exec_start` point.
    let applied = match mode {
        OpenRunMode::Frozen(StartIntake { boundary: frozen, .. }) => {
            Some((frozen.applied.as_slice(), "exec_start"))
        }
        _ => None,
    };
    let receipt = write_intake(
        connection,
        target,
        Some(&claim.run_id),
        &state,
        &inputs,
        prepared,
        Some(&inputs[trigger]),
        guard,
        applied,
        None,
    )
    .await?;
    if let Some(failure) = mode.startup_failure(
        &state.product_id, target.session_id, target.agent_id, &claim.run_id, &claim.lease, receipt.version,
    )? {
        // Intake has already admitted this transaction, and has already raised a
        // subagent's parent for it (SV-10). The terminal still checks the lease.
        // A startup-failure batch projects no model-output card.
        let closed = super::commit::commit_run_advancing(
            connection, failure, RunWriteGuard::unrestricted(), None, ParentAdvance::AlreadyAdvanced,
            &Default::default(),
        ).await?;
        return FailedStartReceipt::from_commit(receipt, closed);
    }
    start_snapshot(connection, claim, &state, receipt).await
}

// The session and credential are locked. Probe only the context prefix and
// post-intake tool state, together with the run clock and live credential. If
// either view needs another statement, check the credential again at the tail.
async fn start_snapshot(
    connection: &mut PgConnection, claim: &Claim, state: &AgentState, receipt: StepIntake,
) -> Result<RunOpening, StoreError> {
    let target = claim.target();
    type StartHead = (String, Option<i64>, i64, bool, bool, bool, f64, Option<f64>, bool);
    let (purpose, rewind, archive, prior, tools, empty, now, started_at, held): StartHead = query_as(concat!(
        "SELECT a.run_purpose, a.rewind_seq, a.context_archive_seq,
          EXISTS (SELECT 1 FROM view_context c WHERE c.product_id=$1 AND c.session_id=$2 AND c.agent_id=$3
                   AND c.state='active' AND c.seq <= $4),
          EXISTS (SELECT 1 FROM view_tool_state t WHERE t.product_id=$1 AND t.session_id=$2 AND t.agent_id=$3), ",
        crate::store::run::empty_archive_directory_sql!(), ",
          EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision, a.started_at,
          EXISTS (SELECT 1 FROM lease l WHERE l.product_id=$1 AND l.session_id=$2 AND l.agent_id=$3
                   AND l.token=$5 AND l.expires_at > ", comparison_now!(), ")
         FROM view_agent a WHERE a.product_id=$1 AND a.session_id=$2 AND a.agent_id=$3 AND a.run_id=$6",
    ))
    .bind(&state.product_id).bind(target.session_id).bind(target.agent_id)
    .bind(signed(receipt.previous.journal_seq)?).bind(&claim.lease.0).bind(&claim.run_id)
    .fetch_one(&mut *connection).await.map_err(StoreError::backend)?;
    if !held { return Err(StoreError::LeaseDenied); }
    let rewind = optional_unsigned(rewind)?;
    if rewind.is_some_and(|seq| seq == 0 || seq > receipt.version.journal_seq) {
        return Err(StoreError::InconsistentState);
    }
    let mut views = crate::store::run::RunSnapshotViews::default();
    if prior {
        (views.context_coordinates, views.context) = read_context(
            connection, target, &state.product_id, Some(receipt.previous.journal_seq),
        ).await?;
    }
    if tools {
        views.tool_state = super::tool_state::read(connection, &state.product_id, target.session_id, target.agent_id).await?;
    }
    let clock = if prior || tools {
        let clock = sample_run_clock(connection, target, &state.product_id).await?;
        require_valid_lease(connection, target, &claim.lease).await?;
        clock
    } else {
        let (now, elapsed) = crate::store::run::sample_clock(now, started_at)?;
        (now, elapsed, empty)
    };
    views.started_run(&claim.run_id, state.parent_agent_id.is_none(), RunPurpose::decode(&purpose)?,
        rewind, unsigned(archive)?, receipt, clock)
}

async fn read_claimed_snapshot(
    connection: &mut PgConnection,
    claim: &Claim,
) -> Result<RunSnapshot, StoreError> {
    let target = claim.target();
    let Some(product_id) = current_lease_product(connection, target, &claim.lease).await? else {
        let only_archived: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1)
                AND NOT EXISTS (SELECT 1 FROM view_agent WHERE session_id = $1 AND agent_id = $2)",
        )
        .bind(target.session_id)
        .bind(target.agent_id)
        .fetch_one(connection)
        .await
        .map_err(StoreError::backend)?;
        return Err(if only_archived { StoreError::SessionArchived } else { StoreError::LeaseDenied });
    };
    super::internal_inbox::require_product_unarchived(connection, &product_id, target.session_id).await?;
    let row = query(
        "SELECT product_id, status, run_id, step, rev, folded_through, config_seq, open_model_seq,
                open_model_outcome, open_tools, last_step_end_seq, last_model_transport, config,
                environment_notice_step,
                context_used, model_metrics, parent_agent_id, last_outcome, blocks IS NOT NULL AS has_pending_blocks,
                COALESCE((SELECT main.journal_head FROM view_agent AS main
                           WHERE main.session_id = view_agent.session_id
                             AND main.product_id = view_agent.product_id
                             AND main.parent_agent_id IS NULL AND main.creation_state = 'created'), 0) AS journal_head
         FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND creation_state = 'created'
           AND status = 'running' AND run_id = $3 AND product_id = $4",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&claim.run_id)
    .bind(product_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::backend)?
    .ok_or(StoreError::RequestConflict)?;
    let state = agent_state(&row)?;
    read_active_snapshot(connection, target, &state, &claim.run_id).await
}

async fn read_claimed_span(
    connection: &mut PgConnection,
    product_id: &str,
    claim: &Claim,
    known: u64,
) -> Result<SubjectSpan, StoreError> {
    let target = claim.target();
    super::internal_inbox::require_product_unarchived(connection, product_id, target.session_id).await?;
    let owner = current_lease_product(connection, target, &claim.lease)
        .await?
        .ok_or(StoreError::LeaseDenied)?;
    if owner != product_id {
        return Err(StoreError::Forbidden);
    }
    let (revision, through, step, model, outcome, tools) =
        query_as::<Postgres, (i64, i64, i64, Option<i64>, Option<String>, Option<String>)>(
        "SELECT rev, folded_through, step, open_model_seq, open_model_outcome, open_tools FROM view_agent
         WHERE session_id = $1 AND agent_id = $2 AND creation_state = 'created'
           AND status = 'running' AND run_id = $3 AND product_id = $4",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&claim.run_id)
    .bind(product_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::backend)?
    .ok_or(StoreError::RequestConflict)?;
    let version = RunVersion {
        revision: unsigned(revision)?,
        journal_seq: unsigned(through)?,
    };
    let open = OpenPointers::decode(
        model.map(unsigned).transpose()?, outcome.as_deref(), tools.as_deref(),
        unsigned(step)?, version.journal_seq,
    )?;
    let answers = OpenPointers::answers_between(open, known, version.journal_seq);
    Ok(SubjectSpan { version, answers })
}

pub(super) async fn current_lease_product(
    connection: &mut PgConnection,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<Option<String>, StoreError> {
    query_scalar(
        concat!("SELECT product_id FROM lease WHERE session_id = $1 AND agent_id = $2 AND token = $3
           AND expires_at > ", comparison_now!(), ""),
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_optional(connection)
    .await
    .map_err(StoreError::backend)
}

pub(super) async fn read_active_run_card(
    connection: &mut PgConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    include_snapshot: bool,
) -> Result<PgRow, StoreError> {
    state.require_active(run_id)?;
    // Stop needs existence only. A recovering owner also needs the tool
    // catalogue and the compaction state of this same committed agent.
    const CARD: &str = " FROM view_agent a JOIN view_timeline t
           USING (product_id, session_id, agent_id)
         WHERE a.product_id = $1 AND a.session_id = $2 AND a.agent_id = $3
           AND t.entry_key = $4 AND t.kind = 'run' AND t.run_id = $4
           AND t.idx = 0 AND t.seq = t.last_seq AND t.seq <= $5 AND t.ended_at IS NULL";
    static RESUME: std::sync::LazyLock<String> = std::sync::LazyLock::new(||
        format!("SELECT a.tool_sources, {}{CARD}", compaction_state::COLUMNS));
    static CHECK: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| format!("SELECT 1{CARD}"));
    query(if include_snapshot { &RESUME } else { &CHECK })
    .bind(&state.product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(run_id)
    .bind(signed(state.version.journal_seq)?)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::backend)?
    .ok_or(StoreError::InconsistentState)
}

async fn read_active_snapshot(
    connection: &mut PgConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
) -> Result<RunSnapshot, StoreError> {
    let card = read_active_run_card(connection, target, state, run_id, true).await?;
    let tool_sources = crate::store::tool_sources::ToolSourceSummaries::decode(
        card.try_get("tool_sources").map_err(StoreError::backend)?,
    )?
        .into_catalogue();
    let open = state.open_pointers()?;
    let seqs = snapshot_sequences(open.as_ref(), state.last_step_end_seq);
    let facts = snapshot_facts(connection, target, &state.product_id, seqs).await?;
    let (open_step, last_step_ended) =
        step_snapshot(run_id, state.step, open, state.last_step_end_seq, facts)?;
    let (context_coordinates, context) = read_context(connection, target, &state.product_id, None).await?;
    let compaction = compaction_state::decode_state(&card, state.version, state.step, open_step.is_some())?;
    let environment_notice_committed = open_step.is_none()
        && state.environment_notice_step == Some(state.step);
    let tool_state = super::tool_state::read(connection, &state.product_id, target.session_id, target.agent_id).await?;
    let (database_now, elapsed_wall_seconds, archive_directory_known_empty) = sample_run_clock(connection, target, &state.product_id).await?;
    Ok(RunSnapshot {
        version: state.version,
        step: state.step,
        environment_notice_committed,
        open_step,
        last_step_ended,
        last_model_transport: decode_last_model_transport(
            run_id,
            state.last_model_transport.as_deref(),
        )?,
        context,
        context_coordinates,
        compaction,
        // The persisted declaration is the baseline for the next config patch;
        // the snapshot hands Runtime the view derived from it. `read_config`
        // has already refused a configuration without a position or a position
        // without its configuration; a Run started by a machine delivery before
        // any product input declared one (D-07) reads with an empty view.
        config: runtime_config(state.read_config()?.as_ref())?.unwrap_or_default(),
        config_seq: state.config_seq,
        tool_state,
        elapsed_wall_seconds,
        database_now,
        archive_directory_known_empty,
        tool_sources,
    })
}

pub(super) async fn read_catalogue_config(
    connection: &mut PgConnection, target: Target<'_>, product_id: &str, seq: NonZeroU64,
) -> Result<CatalogueConfig, StoreError> {
    let (kind, content, digest, format) =
        read_catalogue_fact(connection, target, product_id, seq).await?;
    CatalogueConfig::read(seq, &kind, &content, &digest, format)
}

async fn read_catalogue_fact(
    connection: &mut PgConnection, target: Target<'_>, product_id: &str, seq: NonZeroU64,
) -> Result<(String, String, String, i64), StoreError> {
    let (kind, content, digest, format): (String, String, String, i64) = query_as(
        "SELECT type, content, content_digest, format_version FROM journal
         WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq=$4",
    ).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(signed(seq.get())?)
        .fetch_optional(connection).await.map_err(StoreError::backend)?.ok_or(StoreError::InconsistentState)?;
    Ok((kind, content, digest, format))
}

pub(super) async fn expand_tool_sources(
    connection: &mut PgConnection, target: Target<'_>, product_id: &str, seq: u64, value: Value,
) -> Result<Value, StoreError> {
    let mut configs = std::collections::BTreeMap::new();
    let mut definitions = std::collections::BTreeMap::new();
    for reference in catalogue_references(&value, seq)? {
        match reference {
            CatalogueReference::Config(reference) => {
                let config = read_catalogue_config(connection, target, product_id, reference).await?;
                configs.insert(reference, config);
            }
            CatalogueReference::Definition(reference) => {
                let row = read_catalogue_fact(connection, target, product_id, reference).await?;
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

async fn sample_run_clock(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<(f64, f64, bool), StoreError> {
    let (now, started_at, empty): (f64, Option<f64>, bool) = query_as(concat!(
        "SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision, a.started_at, ",
        crate::store::run::empty_archive_directory_sql!(),
        " FROM view_agent AS a WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_one(connection)
    .await
    .map_err(StoreError::backend)?;
    crate::store::run::sample_clock(now, started_at).map(|(now, elapsed)| (now, elapsed, empty))
}

async fn read_context(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    through: Option<u64>,
) -> Result<(Vec<ContextCoordinate>, Vec<Value>), StoreError> {
    let entries: Vec<(i64, i64, String)> = query_as(
        "SELECT seq, idx, message FROM view_context WHERE session_id = $1 AND agent_id = $2 AND product_id = $3
           AND state = 'active' AND seq <= $4 ORDER BY seq, idx",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .bind(through.map(signed).transpose()?.unwrap_or(i64::MAX))
    .fetch_all(connection)
    .await
    .map_err(StoreError::backend)?;
    let mut summaries = Vec::new();
    let mut messages = Vec::with_capacity(entries.len());
    for (seq, idx, raw) in entries {
        let coordinate = ContextCoordinate {
            seq: unsigned(seq)?,
            idx: unsigned(idx)?,
        };
        let message = Value::Object(decode_config(&raw)?);
        if message["role"] == crate::store::compaction::projection::SUMMARY_ROLE {
            summaries.push((coordinate, message));
        } else {
            messages.push((coordinate, message));
        }
    }
    // Move each summary with its actual coordinate. Retain the original order
    // of all other entries from the same snapshot.
    Ok(summaries.into_iter().chain(messages).unzip())
}

pub(super) type FactRow = (
    i64,
    Option<String>,
    String,
    Option<i64>,
    Option<String>,
    i64,
    String,
    String,
    f64,
);

pub(super) fn stored_fact(row: FactRow) -> Result<StoredFact, StoreError> {
    let (seq, run_id, kind, step, source_key, format, content, digest, occurred_at) = row;
    Ok(StoredFact {
        seq: unsigned(seq)?,
        run_id,
        kind,
        step: optional_unsigned(step)?,
        source_key,
        format,
        content,
        digest,
        occurred_at,
    })
}

async fn snapshot_facts(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    seqs: Vec<u64>,
) -> Result<Vec<StoredFact>, StoreError> {
    if seqs.is_empty() {
        return Ok(Vec::new());
    }
    let seqs = seqs
        .into_iter()
        .map(signed)
        .collect::<Result<Vec<_>, _>>()?;
    query_as::<Postgres, FactRow>(
        "SELECT seq, run_id, type, step, source_key, format_version, content, content_digest, occurred_at
           FROM view_run_step WHERE session_id = $1 AND agent_id = $2 AND product_id = $4 AND seq = ANY($3)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seqs)
    .bind(product_id)
    .fetch_all(connection)
    .await
    .map_err(StoreError::backend)?
    .into_iter()
    .map(stored_fact)
    .collect()
}

struct InboxInput {
    arrival: i64,
    source_key: String,
    title: String,
    body: String,
    wake: bool,
    requested_wake: bool,
    config: String,
    request_id: String,
    source_principal: String,
    metadata: Option<String>,
    received_at: f64,
    attachments: Option<String>,
    compaction_intent: bool,
    into_model_input: bool,
    kind: InternalInboxKind,
    origin: Option<String>,
    /// Declared protocol generation of the inbox row. 1 is the legacy `/v1`
    /// contract; 2 is a next-generation product input whose configuration is
    /// a complete catalog declaration, never a legacy runtime configuration.
    input_format: i64,
}

impl InboxInput {
    /// Whether this row is a next-generation product input: its configuration
    /// is a complete declaration that `catalog_config::resolve` turns into the
    /// Runtime view when the row is read. Internal rows (`input_format = 1`)
    /// keep their own configuration contract.
    fn next_generation(&self) -> bool {
        matches!(self.input_format, crate::store::admission::PENDING_INPUT_FORMAT | crate::store::admission::CONFIG_UPDATE_INPUT_FORMAT)
            && self.kind == InternalInboxKind::UserMessage
            && self.origin.is_none()
    }

    fn is_config_update(&self) -> bool {
        crate::store::admission::is_config_update(self.input_format)
    }

    fn is_pending_compaction(&self) -> bool {
        crate::store::admission::is_pending_compaction(self.input_format, self.compaction_intent)
    }

    fn uses_inherited_config(&self) -> bool {
        self.input_format == crate::store::admission::INHERITED_CONFIG_INPUT_FORMAT
            && self.kind == InternalInboxKind::UserMessage
            && self.origin.is_none()
    }

    fn is_patch(&self) -> bool {
        matches!(self.input_format, crate::store::admission::PATCH_INPUT_FORMAT | crate::store::admission::CONFIG_UPDATE_PATCH_INPUT_FORMAT)
            && self.kind == InternalInboxKind::UserMessage
            && self.origin.is_none()
    }

    fn patch_candidate(&self, current: Option<&Map<String, Value>>) -> Result<Map<String, Value>, &'static str> {
        let patch = decode_config(&self.config).map_err(|_| "config_patch: expected an object")?;
        let empty = Map::new();
        crate::store::config_patch::apply_input(current.unwrap_or(&empty), &patch)
    }

    /// The composed candidate of a next-generation input: its own complete
    /// declaration, without the inherited workspace state the resolver does not
    /// read. Pure, so the same verdict serves the waking selection and the
    /// intake statement without a second source of truth.
    fn candidate(&self) -> Result<Map<String, Value>, StoreError> {
        let mut full = decode_config(&self.config)?;
        full.remove(crate::store::workspace::STATE);
        Ok(full)
    }

    /// The public, safe reason a next-generation input cannot be applied, or
    /// `None` when it can. The reason is a compile-time string from the
    /// resolver, so it names a field and never carries a configuration value or
    /// a credential.
    fn refusal(&self) -> Option<&'static str> {
        if !self.next_generation() {
            return None;
        }
        match self.candidate() {
            Ok(candidate) => crate::store::catalog_config::resolve(&candidate).err(),
            // A row that is not a JSON object cannot be applied either; it is
            // refused with the generic reason rather than failing the batch.
            Err(_) => Some("config: expected an object"),
        }
    }

    /// `journal-core-fields.md#input.rejected`. The refusal is recorded with the
    /// identity the caller already holds (`request_id`, `received_at`) and a safe
    /// reason; the declared configuration and the body stay out of it.
    fn rejected_content(&self, reason: &'static str) -> String {
        json!({
            "request_id": self.request_id,
            "received_at": self.received_at,
            "kind": if self.is_config_update() {
                "config_update"
            } else if self.is_pending_compaction() {
                "compact"
            } else {
                "message"
            },
            "error": { "code": "INVALID_CONFIG", "message": reason },
        })
        .to_string()
    }
}

/// Recover the Runtime configuration according to the format recorded at
/// intake. The persisted declaration is the baseline for the next config
/// patch; this hands Runtime the view derived from it. A declaration that
/// names a generation this provider does not read is refused, never guessed.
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

/// The configuration a start hook reads for a next-generation waking input:
/// the view the Run would execute with, derived from the declaration. Every
/// other row is its own view, read as before.
fn start_hook_config(
    waking: &InboxInput,
    parent: Option<&str>,
    current: Option<&Map<String, Value>>,
    guard: &RunWriteGuard,
) -> Result<Option<Map<String, Value>>, StoreError> {
    if waking.next_generation() {
        // An equivalent declaration derives no new view; the hook then reads
        // the view of the configuration already in force.
        match waking.prepare("", parent, current, None, guard, false)?.runtime {
            Some(runtime) => Ok(Some(runtime)),
            None => runtime_config(current),
        }
    } else if waking.kind == InternalInboxKind::UserMessage {
        if waking.origin.is_none() { Ok(Some(decode_config(&waking.config)?)) }
        else { Ok(waking.prepare("", parent, current, None, guard, false)?.config) }
    } else {
        Ok(current.cloned())
    }
}

fn require_boundary(state: &AgentState, run_id: &str, step: u64) -> Result<(), StoreError> {
    state.require_active(run_id)?;
    if state.open_model_seq.is_some() || state.step != step {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

/// The pending rows a start hook may see. A refused row will never be read,
/// so it is not offered; the refusal itself is what the hook would veto.
fn boundary_messages(inputs: &[InboxInput], prepared: &[Result<PreparedInput, &'static str>]) -> Result<Vec<BoundaryMessage>, StoreError> {
    inputs.iter().zip(prepared).filter(|(_, result)| result.is_ok()).map(|(input, _)| Ok(BoundaryMessage {
        arrival: input.arrival, kind: input.kind.as_str(), source_key: input.source_key.clone(),
        title: input.title.clone(),
        body: if input.is_pending_compaction() { String::new() } else { input.body.clone() },
        product_input: (input.kind == InternalInboxKind::UserMessage && input.origin.is_none())
            .then(|| crate::store::run::BoundaryProductInput::from_inbox(
                &input.request_id, input.input_format, input.compaction_intent, &input.body,
            )).transpose()?,
    })).collect()
}

async fn append_hook_inputs(
    conn: &mut PgConnection, target: Target<'_>, product_id: &str, run_id: &str, inputs: &mut Vec<InboxInput>, frozen: &BoundaryIntake,
) -> Result<(), StoreError> {
    if frozen.injections.is_empty() {
        return Ok(());
    }
    let received_at = query_scalar("SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision")
        .fetch_one(&mut *conn).await.map_err(StoreError::backend)?;
    for injection in &frozen.injections {
        let arrival = query_scalar(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, hook_run_id, product_id)
             SELECT $1, $2, $3, 'system_notice', $4, $5, false, '{}', $3, '{}', $6, $7
             WHERE NOT EXISTS (SELECT 1 FROM run_source_identity
                 WHERE session_id=$1 AND agent_id=$2 AND source_key=$3 AND product_id=$7)
             ON CONFLICT(product_id, session_id, agent_id, source_key) DO NOTHING RETURNING arrival",
        ).bind(target.session_id).bind(target.agent_id).bind(&injection.source_key)
            .bind(injection.title.as_bytes()).bind(injection.body.as_bytes()).bind(run_id).bind(product_id)
            .fetch_optional(&mut *conn).await.map_err(StoreError::backend)?;
        if let Some(arrival) = arrival {
            inputs.push(InboxInput {
                arrival, source_key: injection.source_key.clone(), title: injection.title.clone(), body: injection.body.clone(),
                wake: false, requested_wake: false, config: "{}".into(), request_id: injection.source_key.clone(),
                source_principal: "{}".into(), metadata: None, received_at, attachments: None,
                compaction_intent: false, into_model_input: true, kind: InternalInboxKind::SystemNotice, origin: None,
                input_format: crate::store::admission::INTERNAL_INPUT_FORMAT,
            });
        }
    }
    Ok(())
}

struct PreparedInput {
    tool_state_update: Map<String, Value>,
    message: Value,
    content: String,
    fingerprint: Option<String>,
    config: Option<Map<String, Value>>,
    permissions: Option<Map<String, Value>>,
    /// The Runtime view derived from `config` by the next-generation resolver.
    /// `None` for a legacy input, whose declaration is its own Runtime view.
    runtime: Option<Map<String, Value>>,
}

impl InboxInput {
    fn prepare(
        &self,
        run_id: &str,
        parent: Option<&str>,
        current: Option<&Map<String, Value>>,
        patch_candidate: Option<Map<String, Value>>,
        guard: &RunWriteGuard,
        mid_run: bool,
    ) -> Result<PreparedInput, StoreError> {
        if self.kind == InternalInboxKind::SystemNotice {
            let (message, content) = prepare_hook_input(run_id, &self.source_key, &self.title, &self.body, self.received_at);
            return Ok(PreparedInput { message, content, fingerprint: None, config: None, permissions: None, runtime: None, tool_state_update: Map::new() });
        }
        if self.uses_inherited_config() {
            let plain = PlainInput {
                inbox_arrival: Some(self.arrival),
                title: &self.title, request_id: &self.request_id, wake: self.requested_wake,
                source_principal: &self.source_principal, metadata: self.metadata.as_deref(),
            };
            let (message, content) = if self.is_pending_compaction() {
                (Value::Null, plain.encode_compaction(self.received_at, &self.body, None, false)?)
            } else {
                let mut message = plain_user_message(&self.body, self.received_at, self.attachments.as_deref())?;
                // M-11. Stamped before the content encodes the message.
                if mid_run {
                    crate::store::run::mark_mid_run(&mut message);
                }
                let content = plain.encode_received(&message, None, self.compaction_intent, self.into_model_input)?;
                (message, content)
            };
            return Ok(PreparedInput {
                message, content, fingerprint: None, config: None, permissions: None, runtime: None, tool_state_update: Map::new(),
            });
        }
        if self.kind == InternalInboxKind::UserMessage && self.origin.is_none() {
            let patch = patch_candidate.is_some();
            let mut full = match patch_candidate {
                Some(candidate) => candidate,
                None => decode_config(&self.config)?,
            };
            full.remove(crate::store::workspace::STATE);
            // A next-generation row is a complete declaration: the format is
            // recorded with the committed configuration so the derived Runtime
            // view can be recovered on every later read, and equivalent
            // declarations still deliver the message without becoming a new
            // configuration source. Only the resolver reads the declaration.
            let catalog = self.next_generation() || patch;
            if catalog {
                if let Some(baseline) = current {
                    crate::store::config_patch::reuse_equivalent_secrets(baseline, &mut full, guard.config_secrets())?;
                }
                use crate::store::admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT};
                full.insert(CONFIG_INPUT_FORMAT.into(), Value::from(PENDING_INPUT_FORMAT));
            }
            let full_delta = (!patch).then(|| config_delta(&full, current));
            crate::store::workspace::inherit(&mut full, current)?;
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
            let compact = self.is_pending_compaction();
            let message = if compact {
                Value::Null
            } else {
                let mut message = plain_user_message(&self.body, self.received_at, self.attachments.as_deref())?;
                // M-11. Same pre-encode stamp as the inherited-config path.
                if mid_run {
                    crate::store::run::mark_mid_run(&mut message);
                }
                message
            };
            let plain = PlainInput {
                inbox_arrival: Some(self.arrival),
                title: &self.title,
                request_id: &self.request_id,
                wake: self.requested_wake,
                source_principal: &self.source_principal,
                metadata: self.metadata.as_deref(),
            };
            let content = if compact {
                plain.encode_compaction(self.received_at, &self.body, delta.as_ref(), patch)?
            } else if self.is_config_update() {
                plain.encode_config_update(self.received_at, delta.as_ref(), patch)?
            } else if patch {
                plain.encode_patch_received(&message, delta.as_ref(), self.compaction_intent, self.into_model_input)?
            } else {
                plain.encode_received(&message, delta.as_ref(), self.compaction_intent, self.into_model_input)?
            };
            return Ok(PreparedInput {
                message,
                content,
                fingerprint: None,
                config: changed.then_some(full),
                permissions: None,
                tool_state_update: Map::new(),
                runtime,
            });
        }
        if self.compaction_intent || !self.into_model_input || self.attachments.is_some() {
            return Err(StoreError::InconsistentState);
        }
        let InternalFact {
            message,
            content,
            fingerprint,
            effective_config,
            permissions,
            tool_state_update,
        } = InternalInput {
            inbox_arrival: self.arrival,
            kind: self.kind,
            request_id: &self.request_id,
            title: &self.title,
            body: &self.body,
            requested_wake: self.requested_wake,
            origin: self
                .origin
                .as_deref()
                .ok_or(StoreError::InconsistentState)?,
            config: &self.config,
            principal: &self.source_principal,
            metadata: self.metadata.as_deref(),
            received_at: self.received_at,
        }
        .prepare(parent, current, mid_run)?;
        Ok(PreparedInput {
            message,
            content,
            fingerprint: Some(fingerprint),
            config: effective_config,
            permissions,
            tool_state_update,
            runtime: None,
        })
    }
}

pub(super) async fn consume_manual_compaction(
    connection: &mut PgConnection,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    lease: &LeaseToken,
    guard: &RunWriteGuard,
) -> Result<StepIntake, StoreError> {
    let inputs = read_inputs_matching(connection, target, &state.product_id, true, true).await?;
    // The mailbox row lock may have outlived the lease checked by the caller.
    require_valid_lease(connection, target, lease).await?;
    intake(connection, target, run_id, state, &inputs, None, guard, None).await
}

async fn read_inputs(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Vec<InboxInput>, StoreError> {
    read_inputs_matching(connection, target, product_id, false, true).await
}

async fn read_inputs_matching(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    manual_only: bool,
    locking: bool,
) -> Result<Vec<InboxInput>, StoreError> {
    // Keep the ordered point range and lock only the selected inbox rows.
    // Read by column name: the row has one more column than sqlx's largest
    // tuple FromRow implementation (16), so a tuple cannot carry it.
    macro_rules! inbox_query {
        ($filter:literal) => {
            concat!(
                "SELECT i.arrival, i.source_key, i.title, i.body, i.wake, i.config AS input_config, i.request_id,
                        i.source_principal, i.metadata, COALESCE(r.received_at, 0.0) AS received_at, i.attachments,
                        i.compaction_intent, i.into_model_input, i.kind, i.origin,
                        COALESCE(i.requested_wake, i.wake) AS requested_wake, i.input_format::bigint AS input_format
                 FROM inbox AS i LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
                 WHERE i.session_id = $1 AND i.agent_id = $2 AND i.product_id = $3 AND (",
                $filter, ") ORDER BY i.arrival"
            )
        };
    }
    // HK-14: the current run's own hook notices (veto rows) are read by the next
    // ordinary intake; notices owned by any other run stay untouched (IB-03).
    let statement = if manual_only {
        inbox_query!("i.kind = 'user_message' AND i.compaction_intent")
    } else {
        inbox_query!(
            "i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
             OR (i.kind = 'system_notice' AND i.hook_run_id IS NOT NULL AND i.hook_run_id
                 = (SELECT v.run_id FROM view_agent AS v
                    WHERE v.session_id = i.session_id AND v.agent_id = i.agent_id AND v.product_id = i.product_id))"
        )
    };
    let sql = if locking { format!("{statement} FOR UPDATE OF i") } else { statement.to_owned() };
    let rows = query(&sql)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(product_id)
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)?;
    let mut inputs = rows.iter().map(decode_input).collect::<Result<Vec<_>, StoreError>>()?;
    pending_before_next_compaction(&mut inputs, |input| (input.input_format, input.compaction_intent));
    Ok(inputs)
}

fn decode_input(row: &PgRow) -> Result<InboxInput, StoreError> {
    let string = |name: &'static str| row.try_get::<String, _>(name).map_err(StoreError::backend);
    let optional_string =
        |name: &'static str| row.try_get::<Option<String>, _>(name).map_err(StoreError::backend);
    let flag = |name: &'static str| row.try_get::<bool, _>(name).map_err(StoreError::backend);
    let title = String::from_utf8(row.try_get::<Vec<u8>, _>("title").map_err(StoreError::backend)?)
        .map_err(|_| StoreError::InconsistentState)?;
    let body = String::from_utf8(row.try_get::<Vec<u8>, _>("body").map_err(StoreError::backend)?)
        .map_err(|_| StoreError::InconsistentState)?;
    let received_at: f64 = row.try_get("received_at").map_err(StoreError::backend)?;
    let kind = string("kind")?;
    if !received_at.is_finite() || received_at < 0.0 {
        return Err(StoreError::InconsistentState);
    }
    Ok(InboxInput {
        arrival: row.try_get("arrival").map_err(StoreError::backend)?,
        source_key: string("source_key")?,
        title,
        body,
        wake: flag("wake")?,
        config: string("input_config")?,
        request_id: string("request_id")?,
        source_principal: string("source_principal")?,
        metadata: optional_string("metadata")?,
        received_at,
        attachments: optional_string("attachments")?,
        compaction_intent: flag("compaction_intent")?,
        into_model_input: flag("into_model_input")?,
        kind: InternalInboxKind::from_stored(&kind)?,
        origin: optional_string("origin")?,
        requested_wake: flag("requested_wake")?,
        input_format: row.try_get("input_format").map_err(StoreError::backend)?,
    })
}

fn prepare_inputs(
    inputs: &[InboxInput],
    run_id: &str,
    state: &AgentState,
    guard: &RunWriteGuard,
    mid_run: bool,
) -> Result<Vec<Result<PreparedInput, &'static str>>, StoreError> {
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    let mut current = state.read_config()?;
    let mut prepared = Vec::with_capacity(inputs.len());
    for input in inputs {
        let candidate = if input.is_patch() {
            let candidate = input.patch_candidate(current.as_ref()).and_then(|candidate| {
                crate::store::catalog_config::resolve(&candidate)?;
                Ok(candidate)
            });
            match candidate {
                Ok(candidate) => Some(candidate),
                Err(reason) => {
                    prepared.push(Err(reason));
                    continue;
                }
            }
        } else {
            if input.uses_inherited_config() && current.is_none() {
                prepared.push(Err("config: no effective configuration"));
                continue;
            }
            if let Some(reason) = input.refusal() {
                prepared.push(Err(reason));
                continue;
            }
            None
        };
        let value = input.prepare(run_id, state.parent_agent_id.as_deref(), current.as_ref(), candidate, guard, mid_run)?;
        if let Some(config) = value.config.as_ref() {
            current = Some(config.clone());
        }
        prepared.push(Ok(value));
    }
    Ok(prepared)
}

async fn intake(
    connection: &mut PgConnection,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    inputs: &[InboxInput],
    trigger: Option<&InboxInput>,
    guard: &RunWriteGuard,
    applied: Option<(&[HookAppliedDraft], &str)>,
) -> Result<StepIntake, StoreError> {
    // M-11. This is the step-boundary intake of an already-started Run.
    let prepared = prepare_inputs(inputs, run_id, state, guard, true)?;
    write_intake(connection, target, Some(run_id), state, inputs, prepared, trigger, guard, applied, None).await
}

/// HK-15: every synchronous hook state this agent has committed, by handler id.
///
/// Read from the committed tool-state view only: the next callback's
/// `state_reads` are answered here and never by a Journal re-read. Only keys
/// that carry the `hook:` prefix are offered, so a look-alike such as `hooked`
/// is excluded by the scan itself.
async fn read_hook_states(
    conn: &mut PgConnection, product_id: &str, target: Target<'_>,
) -> Result<BTreeMap<String, Map<String, Value>>, StoreError> {
    // `starts_with` compares the prefix character by character, so the scan
    // does not depend on the database's text collation ordering.
    let rows: Vec<(String, String)> = query_as(
        "SELECT key, value FROM view_tool_state
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND starts_with(key, $4::text)
         ORDER BY key",
    ).bind(product_id).bind(target.session_id).bind(target.agent_id)
        .bind(HOOK_STATE_PREFIX)
        .fetch_all(conn).await.map_err(StoreError::backend)?;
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
/// declared shape (order 8).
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
///
/// Every draft is validated before the first write, so an invalid one leaves
/// the transaction with nothing to roll back. A replayed boundary finds the
/// rows it already committed by source key and drops them here: the replay of
/// a fully committed boundary reports no change at all (IB-03, V-26).
async fn pending_hook_applied(
    conn: &mut PgConnection, target: Target<'_>, product_id: &str, run_id: &str, point: &str,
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
        let committed = query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM run_source_identity
             WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND source_key = $4)",
        ).bind(product_id).bind(target.session_id).bind(target.agent_id).bind(&source_key)
            .fetch_one(&mut *conn).await.map_err(StoreError::backend)?;
        if !committed {
            pending.push(answer.clone());
        }
    }
    Ok(pending)
}
async fn write_intake(
    connection: &mut PgConnection,
    target: Target<'_>,
    run_id: Option<&str>,
    state: &AgentState,
    inputs: &[InboxInput],
    prepared: Vec<Result<PreparedInput, &'static str>>,
    trigger: Option<&InboxInput>,
    guard: &RunWriteGuard,
    applied: Option<(&[HookAppliedDraft], &str)>,
    deferred: Option<&mut Option<DeferredIntake>>,
) -> Result<StepIntake, StoreError> {
    let previous = state.version;
    // HK-15: validate every adopted answer before the first write. A state row
    // names a Run and its read point; an idle batch has neither, so it can
    // carry none.
    let applied = match applied {
        Some((answers, point)) => {
            let run_id = run_id.ok_or(StoreError::RequestConflict)?;
            Some((pending_hook_applied(connection, target, &state.product_id, run_id, point, answers).await?, run_id, point))
        }
        None => None,
    };
    let applied_count = applied.as_ref().map_or(0, |(answers, ..)| answers.len());
    if inputs.is_empty() && applied_count == 0 {
        guard.check()?;
        return Ok(StepIntake::unchanged(
            previous,
            state.config_seq,
            state.context_used,
        ));
    }
    if inputs.is_empty() {
        guard.check()?;
        // A batch of state updates only: no input is read, so the Run keeps its
        // step and the rows take the revision of the read point they belong to.
        return write_hook_applied_only(connection, target, state, applied, guard).await;
    }
    let opening = trigger.is_some();
    let range = IntakeRange::new(previous, state.journal_head, inputs.len(), opening, applied_count)?;
    let (first_input, journal_seq, applied_seq, revision) = (
        range.first_input, range.journal_seq, range.version.journal_seq, range.version.revision,
    );
    let step = if opening { 0 } else { state.step };
    let mut config = state.read_config()?;
    let prior_labels = state.parent_agent_id.is_none()
        .then(|| crate::store::observe::subagent_labels(config.as_ref()));
    let mut context_used = state.context_used;
    let mut intent_through = None;
    let mut has_plain_message = false;
    let mut contents = Vec::with_capacity(inputs.len());
    let mut digests = Vec::with_capacity(inputs.len());
    let mut fingerprints = Vec::with_capacity(inputs.len());
    let mut versions = Vec::with_capacity(inputs.len());
    let mut messages = Vec::with_capacity(inputs.len());
    let mut message_coordinates = Vec::with_capacity(inputs.len());
    let mut tool_state = Vec::new();
    let mut last_config = None;
    let mut config_seq = state.config_seq;
    let mut mcp_config_source = state.mcp_config_source;
    let mut permissions = None;
    // The Runtime view of the last input that changed the configuration. It is
    // the persisted declaration itself, until a next-generation input derives one.
    let mut runtime = None;
    // The Runtime view in force before the input being read. V-19 compares two
    // such views, never two declarations: a declaration keeps the model and the
    // system prompt under `agent`/`models`, so comparing declarations would
    // never notice a changed request basis.
    let mut previous_runtime = runtime_config(config.as_ref())?;
    // HK-15: the adopted state updates' increments, written after the inputs.
    let mut applied_tool_state = Vec::new();
    // Per input, the safe reason it was refused; `None` for a read input.
    let mut refused = Vec::with_capacity(inputs.len());
    for ((seq, input), result) in (first_input..=journal_seq).zip(inputs).zip(prepared) {
        // A next-generation input whose configuration cannot be applied is
        // refused here, in the statement that removes it. The refusal stands
        // on its own: no Run, no step, no message and no configuration change.
        let prepared = match result {
            Ok(prepared) => prepared,
            Err(reason) => {
                let content = input.rejected_content(reason);
                refused.push(Some(reason));
                digests.push(content_digest(&content));
                contents.push(content);
                fingerprints.push(None);
                versions.push(JOURNAL_FORMAT_VERSION);
                continue;
            }
        };
        refused.push(None);
        versions.push(if input.is_patch() {
            crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION
        } else {
            JOURNAL_FORMAT_VERSION
        });
        digests.push(content_digest(&prepared.content));
        let source_bytes = prepared.content.len();
        contents.push(prepared.content);
        fingerprints.push(prepared.fingerprint);
        if input.compaction_intent {
            intent_through = Some(seq);
        }
        if !prepared.tool_state_update.is_empty() {
            let run_id = run_id.ok_or(StoreError::InconsistentState)?;
            tool_state.extend(crate::store::tool_state::tool_state_changes(
                &prepared.tool_state_update, run_id, step,
            ));
        }
        let message = prepared.message;
        let into_context = input.into_model_input
            && (input.kind != InternalInboxKind::UserMessage
                || !input.body.is_empty()
                || message["attachments"]
                    .as_array()
                    .is_some_and(|items| !items.is_empty()));
        // The view this input leaves in force: its own derived view when it
        // changed the configuration, otherwise the one it found in force.
        let effective_runtime = match prepared.config.as_ref() {
            Some(declaration) => Some(prepared.runtime.clone().unwrap_or_else(|| declaration.clone())),
            None => previous_runtime.clone(),
        };
        if let Some(effective) = effective_runtime.as_ref() {
            context_used = intake_usage(
                context_used,
                previous_runtime.as_ref(),
                effective,
                into_context.then_some(&message),
            );
        }
        previous_runtime = effective_runtime;
        if into_context {
            has_plain_message |= input.kind != InternalInboxKind::SystemNotice && !input.compaction_intent;
            messages.push(message);
            message_coordinates.push(ContextCoordinate { seq, idx: 0 });
        }
        if let Some(full) = prepared.config {
            mcp_config_source = catalogue_source_after(
                mcp_config_source,
                config.as_ref().and_then(|fields| fields.get("mcps")),
                full.get("mcps"),
                NonZeroU64::new(seq).filter(|_| input.is_patch()).map(|seq| (seq, source_bytes)),
            );
            runtime = Some(prepared.runtime.unwrap_or_else(|| full.clone()));
            config = Some(full);
            config_seq = seq;
            last_config = Some(input);
        }
        if let Some(latest) = prepared.permissions {
            permissions = Some(latest);
        }
    }
    let effective_config = last_config
        .map(|input| {
            if input.next_generation() || input.is_patch() || input.origin.is_some() || config.as_ref().is_some_and(|c| c.contains_key(crate::store::workspace::STATE)) {
                // The persisted declaration is the baseline for the next
                // config patch. A next-generation one keeps its recorded
                // format marker; the derived Runtime view never lands here.
                config
                    .as_ref()
                    .map(canonical_object)
                    .ok_or(StoreError::InconsistentState)
            } else {
                Ok(input.config.clone())
            }
        })
        .transpose()?;
    let effective_metadata = if let Some(declaration) = permissions {
        let current: Option<String> =
            query_scalar("SELECT metadata FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3")
                .bind(target.session_id)
                .bind(target.agent_id)
                .bind(&state.product_id)
                .fetch_one(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
        let mut current = current
            .as_deref()
            .map(decode_config)
            .transpose()?
            .unwrap_or_default();
        for key in ["permission_policy", "permission_fragment"] {
            current.insert(
                key.to_owned(),
                declaration
                    .get(key)
                    .ok_or(StoreError::InconsistentState)?
                    .clone(),
            );
        }
        Some(canonical_object(&current))
    } else {
        None
    };
    let purpose = if intent_through.is_some() && !has_plain_message {
        RunPurpose::CompactionOnly
    } else {
        RunPurpose::Normal
    };
    let start = trigger.map(|input| {
        let kind = if input.is_pending_compaction() { "compact" } else { input.kind.as_str() };
        let trigger_input_seq = crate::store::run::trigger_input_seq(first_input - 1, inputs.iter().map(|row| row.arrival), input.arrival)?;
        Ok::<_, StoreError>(json!({ "title": input.title, "purpose": purpose, "trigger_input_seq": trigger_input_seq,
            "trigger": { "kind": kind, "request_id": input.request_id } }).to_string())
    }).transpose()?;
    let start_digest = start.as_deref().map(content_digest);
    let declared_main = state.parent_agent_id.is_none();
    let context_rows = message_coordinates
        .iter()
        .zip(&messages)
        .map(|(coordinate, message)| {
            let seq = signed(coordinate.seq)?;
            Ok::<_, StoreError>((seq, format!("ctx:{seq}:0"), journal_clock_message(message)?))
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let mut write = IntakeWrite {
        sid: target.session_id.into(), aid: target.agent_id.into(), rid: run_id.map(str::to_owned),
        inputs: inputs.iter().enumerate().map(|(i, input)| Incoming {
            arrival: input.arrival, source_key: input.source_key.clone(), content: contents[i].clone(),
            digest: digests[i].clone(), fingerprint: fingerprints[i].clone(),
            reason: refused[i].map(str::to_owned), format_version: versions[i],
        }).collect(),
        first_input: signed(first_input)?, step: signed(step)?, start: start.clone(), start_digest: start_digest.clone(),
        title_hex: trigger.map(|input| input.title.as_bytes().iter().map(|v| format!("{v:02x}")).collect()),
        config: effective_config, request_id: last_config.map(|input| input.request_id.clone()),
        principal: last_config.map(|input| input.source_principal.clone()), next_seq: signed(journal_seq)?,
        revision: signed(revision)?, purpose: purpose.as_str().into(), intent: intent_through.map(signed).transpose()?,
        meter: context_used.map(signed).transpose()?, config_seq: signed(config_seq)?, metadata: effective_metadata,
        changed_mcp: mcp_config_source != state.mcp_config_source,
        mcp_seq: mcp_config_source.map(|seq| signed(seq.get())).transpose()?,
        trigger_request: trigger.map(|input| input.request_id.clone()), previous_head: signed(state.journal_head)?,
        is_main: declared_main, parent: None,
        context: context_rows.into_iter().map(|(seq, entry_key, message)| IntakeContext { seq, idx: 0, entry_key, message }).collect(),
    };
    // The producer has not yet entered the business write. Once admitted,
    // database fencing remains authoritative even if the local signal changes.
    guard.check()?;
    if let Some(deferred) = deferred {
        if inputs.len() != 1 || applied_count != 0 || refused.iter().any(Option::is_some)
            || !tool_state.is_empty() || intent_through.is_some() || purpose != RunPurpose::Normal
            || messages.len() != 1 || (opening && write.config.is_none())
            || (!opening && (write.config.is_some() || !declared_main))
        {
            return Err(StoreError::RequestConflict);
        }
        write.parent = state.parent_agent_id.clone();
        let mut facts = Vec::with_capacity(2);
        if let Some(content) = start {
            facts.push(IntakeFact { seq: first_input - 1, step: None, kind: "run.started",
                format_version: JOURNAL_FORMAT_VERSION, content, digest: start_digest.ok_or(StoreError::InconsistentState)?,
                source_key: None, delivery_digest: None, run_id: run_id.map(str::to_owned),
            });
        }
        facts.push(IntakeFact { seq: first_input, step: run_id.map(|_| step), kind: "input.received",
            format_version: versions[0], content: contents.remove(0), digest: digests.remove(0),
            source_key: Some(inputs[0].source_key.clone()), delivery_digest: fingerprints.remove(0),
            run_id: run_id.map(str::to_owned),
        });
        *deferred = Some(DeferredIntake { write, facts });
        return Ok(StepIntake {
            parent_revision: None, previous, version: range.version, messages, message_coordinates, tool_state,
            intent_through, context_used, config: if opening { runtime.or(runtime_config(config.as_ref())?) } else { None },
            config_seq,
        });
    }
    let stored = intake_writes::write(connection, &state.product_id, &[&write]).await?
        .pop().ok_or(StoreError::InconsistentState)?;
    let occurred_at = stored.occurred_at;
    // The intake took `first_input - opening ..= journal_seq` of the session
    // (`run.started` occupies the position before the first input when a run
    // opens). The intake writer moved the session head in that same statement.
    for message in &mut messages {
        stamp_context_message(message, occurred_at);
    }

    if let Some((answers, run_id, point)) = applied.as_ref() {
        // HK-15: one `hook.applied` row per adopted state update, after every
        // input of this batch, in handler declaration order. They take the
        // positions reserved past the inputs, the inputs' revision and their
        // one clock sample, so the state update commits with them or not at all.
        let mut tool_state = Vec::with_capacity(answers.len());
        for (offset, answer) in answers.iter().enumerate() {
            let seq = journal_seq + 1 + offset as u64;
            let source_key = answer.applied_source_key(run_id, point);
            let state_value = answer.state.as_ref().ok_or(StoreError::RequestConflict)?;
            let content = hook_applied_content(answer, state_value);
            query(
                "INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key,
                                      occurred_at, format_version, content, content_digest, delivery_digest, product_id)
                 VALUES ($1, $2, $3, 'hook.applied', $4, $5, $6, $7, $8, $9, $10, NULL, $11)",
            ).bind(target.session_id).bind(target.agent_id).bind(signed(seq)?).bind(run_id)
                .bind(signed(step)?).bind(&source_key).bind(occurred_at).bind(JOURNAL_FORMAT_VERSION)
                .bind(&content).bind(content_digest(&content)).bind(&state.product_id)
                .execute(&mut *connection).await.map_err(StoreError::backend)?;
            tool_state.push(crate::store::hook_state_change(&answer.hook_id, state_value, run_id, step)?);
        }
        // The hook rows took the positions after the inputs. Move the session
        // head with the subject's own upper bound. A main agent is that same
        // row, so both assignments are one UPDATE; a subagent's parent row is
        // a different row and moves in the other CTE.
        let (moved, folded): (i64, i64) = query_as(
            "WITH session_head AS (
                UPDATE view_agent SET journal_head = $4
                WHERE NOT $6::boolean
                  AND product_id = $1 AND session_id = $2
                  AND parent_agent_id IS NULL AND creation_state = 'created'
                  AND journal_head = $5
                RETURNING 1
            ), folded AS (
                UPDATE view_agent SET folded_through = $4,
                       journal_head = CASE WHEN $6::boolean THEN $4 ELSE journal_head END
                WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
                  AND (NOT $6::boolean OR (
                       parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = $5))
                RETURNING 1
            )
            SELECT (SELECT count(*) FROM session_head), (SELECT count(*) FROM folded)",
        )
        .bind(&state.product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(signed(applied_seq)?)
        .bind(signed(journal_seq)?)
        .bind(declared_main)
        .fetch_one(&mut *connection)
        .await
        .map_err(StoreError::backend)?;
        if moved != i64::from(!declared_main) || folded != 1 {
            return Err(StoreError::InconsistentState);
        }
        super::tool_state::apply(connection, &state.product_id, target.session_id, target.agent_id, &tool_state).await?;
        // Runtime applies the same replacement (or clear) to its in-memory view.
        applied_tool_state = tool_state;
    }

    // The Run's own cards and the inputs' are collected and written with one
    // statement per table, the shape the grouped path (`start_batch::persist`)
    // already uses; see `IntakeProjection`.
    let mut projection = super::observe::IntakeProjection::default();
    if let Some(content) = start.as_deref() {
        projection
            .push(
                connection,
                &state.product_id,
                TimelineFact {
                    session_id: target.session_id,
                    agent_id: target.agent_id,
                    seq: first_input - 1,
                    rev: revision,
                    run_id,
                    step: None,
                    kind: "run.started",
                    content,
                    occurred_at,
                },
                declared_main,
            )
            .await?;
    }
    for ((((seq, content), reason), input), format) in
        (first_input..=journal_seq).zip(&contents).zip(&refused).zip(inputs).zip(versions)
    {
        // A refusal is one standalone card: it belongs to no Run and no step.
        let (run_id, step, kind) = match reason {
            Some(_) => (None, None, "input.rejected"),
            None => (run_id, run_id.map(|_| step), "input.received"),
        };
        if input.compaction_intent && reason.is_none() {
            record_compaction_input(
                connection, target, &state.product_id,
                run_id.ok_or(StoreError::InconsistentState)?, signed(seq)?, content, format,
            ).await?;
        }
        if let Some(result) = crate::store::observe::input_result::project(kind, Some(&input.source_key), content)? {
            super::input_result::record(connection, &state.product_id, target.session_id, target.agent_id, signed(seq)?, result).await?;
        }
        projection
            .push(
                connection,
                &state.product_id,
                TimelineFact {
                    session_id: target.session_id,
                    agent_id: target.agent_id,
                    seq,
                    rev: revision,
                    run_id,
                    step,
                    // A user-input or rejected-input card is not model output.
                    kind,
                    content,
                    occurred_at,
                },
                declared_main,
            )
            .await?;
    }
    projection.write(connection, &state.product_id).await?;
    super::tool_state::apply(connection, &state.product_id, target.session_id, target.agent_id, &tool_state).await?;
    // SV-10: a subagent's intake changed its agent-state document (it started or
    // resumed a Run, and may carry new input), so the parent's revision rises in
    // the same transaction. A main agent has no parent to tell.
    let mut parent_revision = None;
    if let Some(parent) = state.parent_agent_id.as_deref() {
        let revision = raise(connection, &state.product_id, target.session_id, target.agent_id, parent).await?;
        parent_revision = Some(crate::store::observe::docs::ParentRevision { agent_id: parent.to_owned(), revision });
    } else if let Some(prior_labels) = prior_labels
        && last_config.is_some()
        && let changed = crate::store::observe::changed_subagent_labels(&prior_labels, config.as_ref())
        && !changed.is_empty()
    {
        query(
            "UPDATE view_agent SET subagent_change_rev = $4
             WHERE product_id = $1 AND session_id = $2 AND parent_agent_id = $3
               AND definition_name = ANY($5::text[])",
        ).bind(&state.product_id).bind(target.session_id).bind(target.agent_id)
            .bind(signed(revision)?).bind(&changed).execute(&mut *connection)
            .await.map_err(StoreError::backend)?;
    }
    // Runtime applies the adopted answers' increments after the inputs' own.
    tool_state.extend(applied_tool_state);
    // The receipt hands Runtime the view derived from the persisted declaration,
    // never the declaration itself. A Mailbox input may wake a new Run without
    // changing its configuration; the opening still carries the view in force.
    let config = if let Some(runtime) = runtime {
        Some(runtime)
    } else if opening {
        runtime_config(config.as_ref())?
    } else {
        None
    };
    Ok(StepIntake {
        parent_revision,
        previous,
        version: RunVersion {
            revision,
            // The batch ends at its last row: an adopted state update that
            // follows the inputs is part of this intake (HK-15).
            journal_seq: applied_seq,
        },
        messages,
        message_coordinates,
        tool_state,
        intent_through,
        context_used,
        config,
        config_seq,
    })
}

/// HK-15: a read point that carries adopted state updates and no input.
///
/// Each answer takes one `hook.applied` row at the Run's current step, in
/// handler declaration order, in one transaction and at one revision. The
/// Run keeps its step (only inputs close one) and reads no inbox row, so the
/// receipt carries no message; Runtime advances by the rows alone.
async fn write_hook_applied_only(
    connection: &mut PgConnection,
    target: Target<'_>,
    state: &AgentState,
    applied: Option<(Vec<HookAppliedDraft>, &str, &str)>,
    guard: &RunWriteGuard,
) -> Result<StepIntake, StoreError> {
    let previous = state.version;
    let mut receipt = StepIntake::unchanged(previous, state.config_seq, state.context_used);
    let Some((answers, run_id, point)) = applied else {
        return Ok(receipt);
    };
    if answers.is_empty() {
        return Ok(receipt);
    }
    let count = u64::try_from(answers.len()).map_err(|_| StoreError::InconsistentState)?;
    // Number from the session's allocation position, as every intake does.
    let first = state
        .journal_head
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    if first <= previous.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    let last = first.checked_add(count - 1).ok_or(StoreError::InconsistentState)?;
    let revision = previous
        .revision
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    let step = state.step;
    let occurred_at: f64 = query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision")
        .fetch_one(&mut *connection).await.map_err(StoreError::backend)?;
    guard.check()?;
    for (offset, answer) in answers.iter().enumerate() {
        let seq = first + offset as u64;
        let source_key = answer.applied_source_key(run_id, point);
        let state_value = answer.state.as_ref().ok_or(StoreError::RequestConflict)?;
        let content = hook_applied_content(answer, state_value);
        query(
            "INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key,
                                  occurred_at, format_version, content, content_digest, delivery_digest, product_id)
             VALUES ($1, $2, $3, 'hook.applied', $4, $5, $6, $7, $8, $9, $10, NULL, $11)",
        ).bind(target.session_id).bind(target.agent_id).bind(signed(seq)?).bind(run_id)
            .bind(signed(step)?).bind(&source_key).bind(occurred_at).bind(JOURNAL_FORMAT_VERSION)
            .bind(&content).bind(content_digest(&content)).bind(&state.product_id)
            .execute(&mut *connection).await.map_err(StoreError::backend)?;
        project_timeline_fact(
            connection,
            &state.product_id,
            TimelineFact {
                session_id: target.session_id,
                agent_id: target.agent_id,
                seq,
                rev: revision,
                run_id: Some(run_id),
                step: Some(step),
                kind: "hook.applied",
                content: &content,
                occurred_at,
            },
            state.parent_agent_id.is_none(),
            // A step-boundary hook state row projects no card.
            None,
        )
        .await?;
        receipt.tool_state.push(crate::store::hook_state_change(&answer.hook_id, state_value, run_id, step)?);
    }
    let declared_main = state.parent_agent_id.is_none();
    let (revised, moved): (Option<i64>, i64) = query_as(
        "WITH session_head AS (
            UPDATE view_agent SET journal_head = $4
            WHERE NOT $6::boolean
              AND product_id = $1 AND session_id = $2
              AND parent_agent_id IS NULL AND creation_state = 'created'
              AND journal_head = $7
            RETURNING 1
        ), revised AS (
            UPDATE view_agent SET folded_through = $4,
                   journal_head = CASE WHEN $6::boolean THEN $4 ELSE journal_head END,
                   rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1
            WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND run_id = $5
              AND (NOT $6::boolean OR (
                   parent_agent_id IS NULL AND creation_state = 'created' AND journal_head = $7))
            RETURNING rev
        )
        SELECT (SELECT rev FROM revised), (SELECT count(*) FROM session_head)",
    )
    .bind(&state.product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(signed(last)?)
    .bind(run_id)
    .bind(declared_main)
    .bind(signed(state.journal_head)?)
    .fetch_one(&mut *connection)
    .await
    .map_err(StoreError::backend)?;
    if moved != i64::from(!declared_main) || unsigned(revised.ok_or(StoreError::InconsistentState)?)? != revision {
        return Err(StoreError::InconsistentState);
    }
    super::tool_state::apply(connection, &state.product_id, target.session_id, target.agent_id, &receipt.tool_state).await?;
    if let Some(parent) = state.parent_agent_id.as_deref() {
        let revision = raise(connection, &state.product_id, target.session_id, target.agent_id, parent).await?;
        receipt.parent_revision = Some(crate::store::observe::docs::ParentRevision {
            agent_id: parent.to_owned(), revision,
        });
    }
    receipt.version = RunVersion { revision, journal_seq: last };
    Ok(receipt)
}

fn decode_config(content: &str) -> Result<Map<String, Value>, StoreError> {
    serde_json::from_str(content).map_err(|_| StoreError::InconsistentState)
}

pub(super) fn signed(value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::InconsistentState)
}

pub(super) fn unsigned(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::InconsistentState)
}

pub(super) fn optional_unsigned(value: Option<i64>) -> Result<Option<u64>, StoreError> {
    value.map(unsigned).transpose()
}
