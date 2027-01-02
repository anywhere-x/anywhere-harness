use std::{collections::{BTreeMap, HashSet}, num::NonZeroU64};

use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde_json::{Map, Value, json};

use crate::store::{
    BoundaryIntake, BoundaryIntakeOutcome, BoundaryMessage, BoundarySnapshot, FailedStartReceipt, HookNotice, HookNoticeState, OpenRunMode, RunOpening, StartBoundary, StartIntake,
    ContextCoordinate, InternalInboxKind, LeaseClaim, LeaseToken, OpenedRun, OpenedRunKind, RunClaimStore,
    RunIntakeStore, RunPurpose, RunSnapshot, RunVersion, RunWriteGuard, StepIntake, StoreError,
    SubjectSpan,
    admission::pending_before_next_compaction,
    commit::projection::{OpenPointers, decode_last_model_transport},
    compaction::usage::intake_usage,
    internal_inbox::InboxDeclaration,
    journal::{JOURNAL_FORMAT_VERSION, content_digest},
    run::{HookAppliedDraft, PlainInput, USER_MESSAGE, config_delta, has_step_boundary, mark_mid_run, plain_user_message, prepare_hook_input},
    tool_sources::{
        CatalogueConfig, CatalogueReference, catalogue_references, catalogue_source_after,
        expand_catalogue_references, read_definition_tools,
    },
    tool_state::HOOK_STATE_PREFIX,
    valid_identifier,
};

use super::{
    SqliteProvider, SqliteStore,
    commit::read_step_snapshot,
    compaction::{read_active_context, read_compaction_state, record_compaction_input},
    database::require_product_unarchived,
    delivery_intake::{InternalReceived, apply_child_configuration, decode_origin, idle_wake_input},
    observe::{TimelineFact, project_timeline_fact},
    parent_revision::{ParentAdvance, raise},
};

#[cfg(test)]
#[path = "run/tests.rs"]
mod intake_tests;

impl RunClaimStore for SqliteProvider {
    async fn claim_lease(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<LeaseClaim, StoreError> {
        let reservation = self.leases.reserve()?;
        self.leases
            .claim_lease(
                reservation,
                product_id.to_owned(),
                session_id.to_owned(),
                agent_id.to_owned(),
                holder.to_owned(),
            )
            .await
    }
}

impl RunIntakeStore for SqliteProvider {
    async fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        validate_identity(session_id, agent_id, run_id)?;
        let reservation = self.observations.reserve()?;
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
        );
        self.observations
            .run(reservation, move |store| {
                let target = Target {
                    session_id: &session,
                    agent_id: &agent,
                };
                store.read_run_snapshot(target, &run, &token)
            })
            .await
            .map_err(snapshot_read_error)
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
        let reservation = self.observations.reserve()?;
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
        );
        let product_id = product_id.to_owned();
        self.observations
            .run(reservation, move |store| {
                let target = Target {
                    session_id: &session,
                    agent_id: &agent,
                };
                store.read_subject_span(&product_id, target, &run, &token, known)
            })
            .await
            .map_err(snapshot_read_error)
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
        let reservation = self.admissions.reserve()?;
        let (session, agent, proposed, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            proposed_run_id.to_owned(),
            token.clone(),
        );
        self.admissions
            .run(reservation, move |store| {
                store.open_run_mode(&session, &agent, &proposed, &token, &mode, &guard)
            })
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
        let reservation = self.admissions.reserve()?;
        let (session, agent, run, token) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            run_id.to_owned(),
            token.clone(),
        );
        self.admissions
            .run(reservation, move |store| {
                store.intake_step_guarded(&session, &agent, &run, &token, &guard)
            })
            .await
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
        let reservation = self.observations.reserve()?;
        let (session, agent, run, token) = (session_id.to_owned(), agent_id.to_owned(), run_id.to_owned(), token.clone());
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let target = Target { session_id: &session, agent_id: &agent };
            let state = require_claim(&tx, target, &token)?;
            require_boundary(&state, &run, step)?;
            let pending = read_inputs(&tx, target, &state)?;
            let snapshot = boundary_snapshot(&tx, target, &state.product_id, &run, step, &pending, hook_states)?;
            tx.commit()?;
            Ok(snapshot)
        }).await.map_err(snapshot_read_error)
    }

    async fn intake_frozen_step(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
        step: u64, intake: BoundaryIntake, guard: RunWriteGuard,
    ) -> Result<BoundaryIntakeOutcome, StoreError> {
        let reservation = self.admissions.reserve()?;
        let (session, agent, run, token) = (session_id.to_owned(), agent_id.to_owned(), run_id.to_owned(), token.clone());
        self.admissions.run(reservation, move |store| {
            let target = Target { session_id: &session, agent_id: &agent };
            store.write_guarded(&guard, |tx| {
                let state = require_claim(tx, target, &token)?;
                require_boundary(&state, &run, step)?;
                let mut inputs = read_inputs(tx, target, &state)?;
                intake.retain_frozen(&mut inputs, |input| input.arrival)?;
                if let Some(failure) = intake.failure(
                    &state.product_id, &session, &agent, &run, &token, state.version,
                )? {
                    let committed = super::commit::write_batch(tx, target, &state, &failure, ParentAdvance::First)?;
                    return Ok(BoundaryIntakeOutcome::Failed(committed));
                }
                append_hook_inputs(tx, target, &state.product_id, &run, &mut inputs, &intake)?;
                let point = format!("step:{step}");
                let receipt = consume(tx, target, Some(&run), &state, &inputs, None, &guard, |_| true,
                    Some((intake.applied.as_slice(), point.as_str(), step)))?;
                SqliteStore::require_lease(tx, &session, &agent, &token)?;
                Ok(BoundaryIntakeOutcome::Read(receipt))
            })
        }).await
    }

    async fn hook_notice_state(
        &self, session_id: &str, agent_id: &str, run_id: &str, token: &LeaseToken,
    ) -> Result<HookNoticeState, StoreError> {
        let reservation = self.observations.reserve()?;
        let (session, agent, run, token) = (
            session_id.to_owned(), agent_id.to_owned(), run_id.to_owned(), token.clone(),
        );
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let target = Target { session_id: &session, agent_id: &agent };
            let state = require_claim(&tx, target, &token)?;
            let pending = tx.prepare_cached(
                "SELECT source_key FROM inbox WHERE session_id=?1 AND agent_id=?2
                   AND product_id=?3 AND source_key IS NOT NULL",
            )?.query_map(params![session, agent, state.product_id], |row| row.get(0))?
                .collect::<Result<HashSet<_>, _>>()?;
            let committed = tx.prepare_cached(
                "SELECT source_key FROM run_source_identity WHERE session_id=?1 AND agent_id=?2
                 AND run_id=?3 AND product_id=?4 AND kind IN ('input.received', 'hook.applied')",
            )?.query_map(params![session, agent, run, state.product_id], |row| row.get(0))?
                .collect::<Result<HashSet<_>, _>>()?;
            tx.commit()?;
            Ok(HookNoticeState { pending, committed })
        }).await.map_err(snapshot_read_error)
    }

    async fn write_hook_notice_with_state(
        &self, session_id: &str, agent_id: &str, notice: &HookNotice<'_>, token: &LeaseToken,
        rows: &[crate::store::RunCommitRow],
    ) -> Result<(bool, Option<crate::store::RunCommitOutcome>), StoreError> {
        let reservation = self.admissions.reserve()?;
        let rows = rows.to_vec();
        let (session, agent, run_id, source_key, title, body, token) = (
            session_id.to_owned(), agent_id.to_owned(), notice.run_id.to_owned(),
            notice.source_key.to_owned(), notice.title.to_owned(), notice.body.to_owned(), token.clone(),
        );
        self.admissions.run(reservation, move |store| {
            let target = Target { session_id: &session, agent_id: &agent };
            store.write_guarded(&RunWriteGuard::unrestricted(), |tx| {
                let state = require_claim(tx, target, &token)?;
                require_active(&state, &run_id)?;
                let written = tx.prepare_cached(
                    "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, hook_run_id, product_id)
                     SELECT ?1, ?2, ?3, 'system_notice', ?4, ?5, 0, '{}', ?3, '{}', ?6, ?7
                     WHERE NOT EXISTS (SELECT 1 FROM run_source_identity
                         WHERE session_id=?1 AND agent_id=?2 AND source_key=?3 AND product_id=?7)
                     ON CONFLICT(product_id, session_id, agent_id, source_key) DO NOTHING RETURNING arrival",
                )?.query_row(params![session, agent, source_key, title, body, run_id, state.product_id], |row| row.get::<_, i64>(0))
                    .optional()?.is_some();
                let applied = if written {
                    crate::store::run::prepare_stop_applied(crate::store::RunCommit {
                        product_id: &state.product_id, session_id: &session, agent_id: &agent,
                        run_id: &run_id, lease: &token, expected: state.version, rows: &rows,
                    })?.map(|request| super::commit::write_batch(tx, target, &state, &request,
                        super::parent_revision::ParentAdvance::First)).transpose()?
                } else { None };
                SqliteStore::require_lease(tx, &session, &agent, &token)?;
                Ok((written, applied))
            })
        }).await
    }
}

impl SqliteStore {
    fn read_run_snapshot(
        &self,
        target: Target<'_>,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<RunSnapshot, StoreError> {
        let transaction = self.connection()?.unchecked_transaction()?;
        let state = require_claim(&transaction, target, token)?;
        let snapshot = read_active_snapshot(&transaction, target, run_id, &state)?;
        Self::require_lease(&transaction, target.session_id, target.agent_id, token)?;
        transaction.commit()?;
        Ok(snapshot)
    }

    fn read_subject_span(
        &self,
        product_id: &str,
        target: Target<'_>,
        run_id: &str,
        token: &LeaseToken,
        known: u64,
    ) -> Result<SubjectSpan, StoreError> {
        let transaction = self.connection()?.unchecked_transaction()?;
        let state = require_claim(&transaction, target, token)?;
        if state.product_id != product_id {
            return Err(StoreError::Forbidden);
        }
        require_active(&state, run_id)?;
        let version = state.version;
        let answers = OpenPointers::answers_between(state.open_pointers()?, known, version.journal_seq);
        Self::require_lease(&transaction, target.session_id, target.agent_id, token)?;
        transaction.commit()?;
        Ok(SubjectSpan { version, answers })
    }

    pub fn open_run(
        &mut self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
    ) -> Result<Option<OpenedRun>, StoreError> {
        match self.open_run_mode(session_id, agent_id, proposed_run_id, token, &OpenRunMode::Direct,
            &RunWriteGuard::unrestricted())? {
            RunOpening::Opened(opened) => Ok(opened),
            RunOpening::IdleIntake(_) => Ok(None),
            RunOpening::Boundary(_) | RunOpening::FailedStart(_) => Err(StoreError::InconsistentState),
        }
    }

    fn open_run_mode(
        &mut self, session_id: &str, agent_id: &str, proposed_run_id: &str, token: &LeaseToken,
        mode: &OpenRunMode, guard: &RunWriteGuard,
    ) -> Result<RunOpening, StoreError> {
        validate_identity(session_id, agent_id, proposed_run_id)?;
        let target = Target {
            session_id,
            agent_id,
        };
        self.write_guarded(guard, |transaction| {
            let state = require_claim(transaction, target, token)?;
            if state.status == "running" {
                if matches!(mode, OpenRunMode::Frozen(_)) {
                    return Err(StoreError::RequestConflict);
                }
                // S-04. A queued claim can race with a newly parked Run.
                if super::blocking::has_pending(transaction, target, &state.product_id)? {
                    super::blocking::release_for_block(transaction, target, token)?;
                    return Ok(RunOpening::Opened(None));
                }
                let run_id = state
                    .run_id
                    .as_deref()
                    .ok_or(StoreError::InconsistentState)?;
                let snapshot = read_active_snapshot(transaction, target, run_id, &state)?;
                let wall_sampled_at = tokio::time::Instant::now();
                Self::require_lease(transaction, session_id, agent_id, token)?;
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
            verify_idle_position(transaction, session_id, &state)?;

            let mut inputs = read_inputs(transaction, target, &state)?;
            if let OpenRunMode::Frozen(StartIntake { boundary: intake, .. }) = mode {
                intake.retain_frozen(&mut inputs, |input| input.arrival)?;
            }
            // A next-generation input the resolver refuses can never wake a Run.
            // It is retired by the same transaction that reads the batch, so a
            // refusal beside a valid input does not block it, and a batch of
            // only refusals leaves the agent idle.
            let mut effective = read_config(transaction, target, &state.product_id)?;
            let mut refused = HashSet::new();
            let mut hook_config = None;
            for input in &inputs {
                if let Some(_reason) = refusal_on(input, effective.as_ref()) {
                    refused.insert(input.arrival);
                    continue;
                }
                let prepared = prepare_input(input, proposed_run_id, state.parent_agent_id.as_deref(), effective.as_ref(), guard, false)?;
                if matches!(mode, OpenRunMode::PrepareBoundary) && input.can_start && !is_config_update(input) && hook_config.is_none() {
                    hook_config = Some(if let Some(runtime) = prepared.runtime.as_ref() {
                        Some(runtime.clone())
                    } else if let Some(declaration) = prepared.effective.as_ref() {
                        runtime_config(Some(declaration))?
                    } else {
                        runtime_config(effective.as_ref())?
                    });
                }
                if let Some(config) = prepared.effective {
                    effective = Some(config);
                }
            }
            let waking = match mode {
                OpenRunMode::Frozen(StartIntake { trigger_arrival, .. }) => inputs.iter().find(|input| input.can_start && !is_config_update(input) && input.arrival == *trigger_arrival && !refused.contains(&input.arrival)),
                _ => inputs.iter().find(|input| input.can_start && !is_config_update(input) && !refused.contains(&input.arrival)),
            };
            let Some(waking) = waking else {
                // Idle intake may commit configuration updates and refusals.
                let receipt = consume(transaction, target, None, &state, &inputs, None, guard,
                    |input| is_config_update(input) || refused.contains(&input.arrival), None)?;
                let deleted = transaction.execute(
                    concat!("DELETE FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND token = ?3
                       AND expires_at > ", super::database::comparison_now!(), ""),
                    params![session_id, agent_id, token.0],
                )?;
                if deleted != 1 {
                    return Err(StoreError::LeaseDenied);
                }
                return Ok(if inputs.iter().any(is_config_update) {
                    RunOpening::IdleIntake(receipt.into())
                } else {
                    RunOpening::Opened(None)
                });
            };
            if matches!(mode, OpenRunMode::PrepareBoundary) {
                if let Some(config) = hook_config.flatten().filter(has_step_boundary) {
                    require_unused_run_id(transaction, &state.product_id, session_id, proposed_run_id)?;
                    Self::require_lease(transaction, session_id, agent_id, token)?;
                    // HK-15: the execution-start callback reads back the states
                    // an earlier Run of this agent committed, from the view.
                    let hook_states = read_hook_states(transaction, &state.product_id, target)?;
                    return Ok(RunOpening::Boundary(Box::new(StartBoundary {
                        trigger_arrival: waking.arrival, is_main: state.parent_agent_id.is_none(), config,
                        snapshot: BoundarySnapshot {
                            pending: boundary_messages(&inputs)?, compacted: false, seen_sources: HashSet::new(),
                            hook_states,
                        },
                    })));
                }
            }
            let (title, request_id, kind) = (waking.title.clone(), waking.request_id.clone(), waking.kind.clone());
            let start = RunStart {
                title: &title, request_id: &request_id, arrival: waking.arrival,
                kind: if is_pending_compaction(waking) { "compact" } else { &kind },
            };
            if let OpenRunMode::Frozen(StartIntake { boundary: intake, .. }) = mode {
                append_hook_inputs(transaction, target, &state.product_id, proposed_run_id, &mut inputs, intake)?;
            }
            let applied = match mode {
                OpenRunMode::Frozen(StartIntake { boundary, .. }) => {
                    Some((boundary.applied.as_slice(), "exec_start", 0))
                }
                _ => None,
            };
            let receipt = consume(
                transaction,
                target,
                Some(proposed_run_id),
                &state,
                &inputs,
                Some(start),
                guard,
                |_| true,
                applied,
            )?;
            let current = read_agent_state(transaction, target, &state.product_id)?;
            if let Some(failure) = mode.startup_failure(&current.product_id, session_id, agent_id, proposed_run_id, token, receipt.version)? {
                // `consume` above already raised the parent for this transaction.
                let closed = super::commit::write_batch(transaction, target, &current, &failure, ParentAdvance::AlreadyAdvanced)?;
                return FailedStartReceipt::from_commit(receipt, closed);
            }
            let (context_coordinates, context) = read_context(transaction, target, &current.product_id)?;
            let compaction = read_compaction_state(transaction, target, &current)?;
            let tool_state = super::tool_state::read(
                transaction, &current.product_id, target.session_id, target.agent_id,
            )?;
            let (database_now, elapsed_wall_seconds, archive_directory_known_empty) = sample_run_clock(transaction, target, &current.product_id)?;
            let snapshot = RunSnapshot {
                version: receipt.version,
                step: 0,
                environment_notice_committed: false,
                open_step: None,
                last_step_ended: None,
                last_model_transport: None,
                context, context_coordinates, compaction,
                config: receipt.config.unwrap_or_default(),
                config_seq: receipt.config_seq,
                tool_state,
                tool_sources: Default::default(),
                elapsed_wall_seconds,
                database_now,
                archive_directory_known_empty,
            };
            let wall_sampled_at = tokio::time::Instant::now();
            Self::require_lease(transaction, session_id, agent_id, token)?;
            Ok(RunOpening::Opened(Some(OpenedRun {
                kind: OpenedRunKind::Started,
                start_transition: Some(crate::store::RunStartTransition {
                    previous: receipt.previous,
                    parent_revision: receipt.parent_revision,
                }),
                run_id: proposed_run_id.to_owned(),
                is_main: state.parent_agent_id.is_none(),
                snapshot,
                wall_sampled_at,
            })))
        })
    }

    /// Check archive membership, the exact lease and the agent's current Run and
    /// watermark. Read this agent's pending plain inputs and, for a nonempty batch,
    /// their effective configuration baseline. The hot path reads these point rows
    /// and the ordered inbox range, then appends to the Journal and context view.
    pub fn intake_step(
        &mut self,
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
            &RunWriteGuard::unrestricted(),
        )
    }

    fn intake_step_guarded(
        &mut self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: &RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        self.intake_step_with_probe(
            Target {
                session_id,
                agent_id,
            },
            run_id,
            token,
            guard,
            |_| {},
        )
    }

    fn intake_step_with_probe(
        &mut self,
        target: Target<'_>,
        run_id: &str,
        token: &LeaseToken,
        guard: &RunWriteGuard,
        after_probe: impl FnOnce(bool),
    ) -> Result<StepIntake, StoreError> {
        validate_identity(target.session_id, target.agent_id, run_id)?;
        let empty = self
            .probe_empty_step(target, run_id, token)
            .map_err(snapshot_read_error)?;
        // Test seam at the end of the read statement, with no transaction held.
        after_probe(empty.is_some());
        if let Some(receipt) = empty {
            guard.check()?;
            return Ok(receipt);
        }
        // A miss carries no facts into the write transaction. Writers may have
        // changed the claim, step or eligible inputs since the read statement.
        self.write_guarded(guard, |transaction| {
            let state = require_claim(transaction, target, token)?;
            require_active(&state, run_id)?;
            if state.open_model_seq.is_some() {
                return Err(StoreError::RequestConflict);
            }
            let inputs = read_inputs(transaction, target, &state)?;
            let receipt = consume(transaction, target, Some(run_id), &state, &inputs, None, guard, |_| true, None)?;
            Self::require_lease(transaction, target.session_id, target.agent_id, token)?;
            Ok(receipt)
        })
    }

    fn probe_empty_step(
        &self,
        target: Target<'_>,
        run_id: &str,
        token: &LeaseToken,
    ) -> Result<Option<StepIntake>, StoreError> {
        // This positive-only probe mirrors the hot claim/state checks. The
        // NOT EXISTS uses the read_inputs eligibility, including non-waking inputs.
        let receipt = self
            .connection()?
            .prepare_cached(
                concat!("SELECT a.rev, a.folded_through, a.config_seq, a.context_used
             FROM view_agent AS a JOIN lease AS l USING (session_id, agent_id, product_id)
             WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.run_id = ?3
               AND a.creation_state = 'created' AND a.status = 'running'
               AND l.token = ?4 AND l.expires_at > ", super::database::comparison_now!(), "
               AND a.open_model_seq IS NULL
               AND typeof(a.step) = 'integer' AND a.step >= 0
               AND typeof(a.rev) = 'integer' AND a.rev >= 0
               AND typeof(a.folded_through) = 'integer' AND a.folded_through > 0
               AND typeof(a.config_seq) = 'integer' AND a.config_seq BETWEEN 0 AND a.folded_through
               AND (a.config_seq > 0 OR a.config IS NULL)
               AND (a.last_step_end_seq IS NULL OR (typeof(a.last_step_end_seq) = 'integer'
                    AND a.last_step_end_seq BETWEEN 1 AND a.folded_through))
               AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND product_id = a.product_id)
               AND NOT EXISTS (SELECT 1 FROM inbox AS i WHERE i.session_id = ?1 AND i.agent_id = ?2
                    AND i.product_id = a.product_id
                    AND (i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
                         OR (i.kind = 'system_notice' AND i.hook_run_id IS NOT NULL AND i.hook_run_id
                             = (SELECT v.run_id FROM view_agent AS v
                                WHERE v.session_id = i.session_id AND v.agent_id = i.agent_id
                                  AND v.product_id = i.product_id))))"),
            )?
            .query_row(
                params![target.session_id, target.agent_id, run_id, &token.0],
                |row| {
                    let version = RunVersion {
                        revision: row_sequence(row, 0)?,
                        journal_seq: row_sequence(row, 1)?,
                    };
                    Ok(StepIntake::unchanged(version, row_sequence(row, 2)?, optional_count(row, 3)?))
                },
            )
            .optional()?;
        Ok(receipt)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Target<'a> {
    pub(super) session_id: &'a str,
    pub(super) agent_id: &'a str,
}

pub(super) struct AgentState {
    pub(super) product_id: String,
    status: String,
    pub(super) parent_agent_id: Option<String>,
    last_outcome: Option<String>,
    pub(super) run_id: Option<String>,
    pub(super) step: u64,
    pub(super) environment_notice_step: Option<u64>,
    pub(super) version: RunVersion,
    pub(super) config_seq: u64,
    pub(super) mcp_config_source: Option<NonZeroU64>,
    pub(super) context_used: Option<u64>,
    pub(super) model_metrics: Option<String>,
    pub(super) open_model_seq: Option<u64>,
    pub(super) last_step_end_seq: Option<u64>,
    /// The other two open-step columns, read with `open_model_seq` in the same
    /// statement. They are decoded on demand so a path that never looks at the
    /// open step keeps ignoring a representation it does not use.
    open_model_outcome: Option<String>,
    open_tools: Option<String>,
    pub(super) pending_manual_compaction: bool,
    /// What the public agent document takes from this row, as the commit found
    /// it, for the one shape that publishes straight out of its transaction
    /// (a main agent's text-only final batch, C-03). `None` for every other
    /// read: the statement only builds it when the caller asked for the
    /// manual-compaction check, which is that same shape.
    pub(super) document: Option<AgentDocumentSource>,
    /// CF-30: the provider's mask builder and memo, for the timeline cards this
    /// transaction projects. Shared, so a factory wired later is seen here too.
    pub(super) masks: crate::store::step_mask::MaskState,
}

/// The columns of a `view_agent` row that a commit leaves untouched and its
/// public agent document still needs, read by the commit's own first statement.
/// Everything else in that document the commit knows because it wrote it.
pub(super) struct AgentDocumentSource {
    /// The product that owns the session, which the reader takes from the main
    /// agent's row. `None` when that product is not enabled: the reader then
    /// finds no agent, and there is nothing to publish.
    pub(super) owner: Option<String>,
    pub(super) suspended: bool,
    pub(super) inbox_rev: i64,
    pub(super) reset_rev: i64,
    pub(super) last_title: Option<String>,
    pub(super) started_at: Option<f64>,
    pub(super) last_input_at: Option<f64>,
    pub(super) metadata: Option<String>,
    pub(super) config: Option<String>,
    pub(super) config_request_id: Option<String>,
    pub(super) tool_sources: Option<String>,
    pub(super) inherited_subagents: Option<String>,
    pub(super) last_child_change: Option<i64>,
    pub(super) pending_children: bool,
}

impl AgentDocumentSource {
    /// Columns 14 onward of the commit's agent-state statement, which carry a
    /// value only for the text-only final batch. `owner` is `None` when the
    /// owning product is not enabled: the reader then finds no agent.
    fn read(row: &Row<'_>) -> rusqlite::Result<Option<Self>> {
        let owner: Option<String> = row.get(14)?;
        let Some(owner) = owner else { return Ok(None) };
        Ok(Some(Self {
            owner: (row.get::<_, bool>(15)?).then_some(owner),
            suspended: row.get(16)?,
            inbox_rev: row.get(17)?,
            reset_rev: row.get(18)?,
            last_title: row.get(19)?,
            started_at: row.get(20)?,
            metadata: row.get(21)?,
            config: row.get(22)?,
            config_request_id: row.get(23)?,
            tool_sources: row.get(24)?,
            last_child_change: row.get(25)?,
            pending_children: row.get(32)?,
            inherited_subagents: row.get(27)?,
            last_input_at: row.get(29)?,
        }))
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

pub(super) fn require_claim(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    token: &LeaseToken,
) -> Result<AgentState, StoreError> {
    let (product_id, _) = SqliteStore::require_lease_product(transaction, target.session_id, target.agent_id, token)?;
    require_product_unarchived(transaction, &product_id, target.session_id)?;
    read_agent_state(transaction, target, &product_id)
}

pub(super) fn read_active_run_card(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
    include_tool_sources: bool,
) -> Result<Option<String>, StoreError> {
    require_active(state, run_id)?;
    let through = sql_sequence(state.version.journal_seq)?;
    transaction.prepare_cached(
        "SELECT CASE WHEN ?6 THEN a.tool_sources END
         FROM view_agent a JOIN view_timeline t
           USING (product_id, session_id, agent_id)
         WHERE a.product_id = ?1 AND a.session_id = ?2 AND a.agent_id = ?3
           AND t.entry_key = ?4 AND t.kind = 'run' AND t.run_id = ?4
           AND t.idx = 0 AND t.seq = t.last_seq AND t.seq <= ?5
           AND json_extract(t.payload, '$.ended_at') IS NULL",
    )?.query_row(
        params![state.product_id, target.session_id, target.agent_id, run_id, through, include_tool_sources],
        |row| row.get(0),
    ).optional()?.ok_or(StoreError::InconsistentState)
}

fn read_active_snapshot(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    run_id: &str,
    state: &AgentState,
) -> Result<RunSnapshot, StoreError> {
    let sources = read_active_run_card(transaction, target, run_id, state, true)?;
    let tool_sources = crate::store::tool_sources::ToolSourceSummaries::decode(sources.as_deref())?
        .into_catalogue();
    let (open_step, last_step_ended) = read_step_snapshot(transaction, target, state, run_id)?;
    let (context_coordinates, context) = read_context(transaction, target, &state.product_id)?;
    let compaction = read_compaction_state(transaction, target, state)?;
    let config = read_config(transaction, target, &state.product_id)?;
    if config.is_some() != (state.config_seq != 0) {
        return Err(StoreError::InconsistentState);
    }
    // The persisted declaration is the baseline for the next config patch; the
    // snapshot hands Runtime the view derived from it.
    let config = runtime_config(config.as_ref())?;
    let environment_notice_committed = open_step.is_none()
        && state.environment_notice_step == Some(state.step);
    let tool_state = super::tool_state::read(transaction, &state.product_id, target.session_id, target.agent_id)?;
    let last_model_transport = read_last_model_transport(transaction, target, &state.product_id, run_id)?;
    let (database_now, elapsed_wall_seconds, archive_directory_known_empty) = sample_run_clock(transaction, target, &state.product_id)?;
    Ok(RunSnapshot {
        version: state.version,
        step: state.step,
        environment_notice_committed,
        open_step,
        last_step_ended,
        context, context_coordinates, compaction,
        config: config.unwrap_or_default(),
        config_seq: state.config_seq,
        tool_state,
        last_model_transport,
        elapsed_wall_seconds,
        database_now,
        archive_directory_known_empty,
        tool_sources,
    })
}

pub(super) fn read_catalogue_config(
    transaction: &Transaction<'_>, target: Target<'_>, product_id: &str, seq: NonZeroU64,
) -> Result<CatalogueConfig, StoreError> {
    let (kind, content, digest, format) =
        read_catalogue_fact(transaction, target, product_id, seq)?;
    CatalogueConfig::read(seq, &kind, &content, &digest, format)
}

fn read_catalogue_fact(
    transaction: &Transaction<'_>, target: Target<'_>, product_id: &str, seq: NonZeroU64,
) -> Result<(String, String, String, i64), StoreError> {
    let (kind, content, digest, format) = transaction.prepare_cached(
        "SELECT type, content, content_digest, format_version FROM journal
         WHERE product_id=?1 AND session_id=?2 AND agent_id=?3 AND seq=?4",
    )?.query_row(params![product_id, target.session_id, target.agent_id, sql_sequence(seq.get())?], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))
    }).optional()?.ok_or(StoreError::InconsistentState)?;
    Ok((kind, content, digest, format))
}

pub(super) fn expand_tool_sources(
    transaction: &Transaction<'_>, target: Target<'_>, product_id: &str, seq: u64, value: Value,
) -> Result<Value, StoreError> {
    let mut configs = std::collections::BTreeMap::new();
    let mut definitions = std::collections::BTreeMap::new();
    for reference in catalogue_references(&value, seq)? {
        match reference {
            CatalogueReference::Config(reference) => {
                let config = read_catalogue_config(transaction, target, product_id, reference)?;
                configs.insert(reference, config);
            }
            CatalogueReference::Definition(reference) => {
                let row = read_catalogue_fact(transaction, target, product_id, reference)?;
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

fn snapshot_read_error(error: StoreError) -> StoreError {
    use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked};

    match error {
        StoreError::Backend(cause)
            if matches!(
                cause
                    .downcast_ref::<rusqlite::Error>()
                    .and_then(rusqlite::Error::sqlite_error_code),
                Some(DatabaseBusy | DatabaseLocked)
            ) =>
        {
            StoreError::Retryable(cause)
        }
        error => error,
    }
}

pub(super) fn read_agent_state(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
) -> Result<AgentState, StoreError> {
    // A read that projects no card: no mask builder, no configuration read.
    read_agent_state_for_commit(transaction, target, false, false, product_id, &Default::default())
}



pub(super) fn read_agent_state_for_commit(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    check_manual_compaction: bool,
    read_document: bool,
    product_id: &str,
    masks: &crate::store::step_mask::MaskState,
) -> Result<AgentState, StoreError> {
    // CF-30: a wired deployment reads the configuration in this same statement
    // (no extra statement), whatever else the caller asked for: the mask of the
    // cards a batch projects is built from it.
    let read_document = read_document || masks.is_wired();
    let (state, model_seq, end_seq, mcp_config_source) = transaction
        .prepare_cached(
            "SELECT status, run_id, step, rev, folded_through, config_seq, open_model_seq,
                    last_step_end_seq, context_used, parent_agent_id, last_outcome,
                    open_model_outcome, open_tools,
                    CASE WHEN ?5 THEN compaction_intent_seq IS NOT NULL OR EXISTS (
                        SELECT 1 FROM inbox AS i WHERE i.session_id = ?1 AND i.agent_id = ?2
                          AND i.product_id = ?4 AND i.kind = 'user_message' AND i.compaction_intent = 1
                    ) ELSE 0 END,
                    CASE WHEN ?3 THEN product_id END,
                    CASE WHEN ?3 THEN EXISTS (SELECT 1 FROM products p
                        WHERE p.id = view_agent.product_id AND p.status = 'enabled') END,
                    CASE WHEN ?3 THEN blocks IS NOT NULL END,
                    CASE WHEN ?3 THEN inbox_rev END,
                    CASE WHEN ?3 THEN timeline_reset_rev END,
                    CASE WHEN ?3 THEN last_title END,
                    CASE WHEN ?3 THEN started_at END,
                    CASE WHEN ?3 THEN metadata END,
                    CASE WHEN ?3 THEN config END,
                    CASE WHEN ?3 THEN config_request_id END,
                    CASE WHEN ?3 THEN tool_sources END,
                    CASE WHEN ?3 THEN (SELECT c.subagent_change_rev FROM view_agent AS c
                        WHERE c.session_id = view_agent.session_id
                          AND c.parent_agent_id = view_agent.agent_id
                          AND c.product_id = view_agent.product_id
                        ORDER BY c.subagent_change_rev DESC LIMIT 1) END,
                    product_id, CASE WHEN ?3 THEN inherited_subagents END,
                    json_extract(config_sources, '$.mcps'), CASE WHEN ?3 THEN last_input_at END,
                    environment_notice_step, model_metrics,
                    CASE WHEN ?3 THEN EXISTS (SELECT 1 FROM view_agent AS c
                        WHERE c.product_id = view_agent.product_id AND c.session_id = view_agent.session_id
                          AND c.parent_agent_id = view_agent.agent_id
                          AND c.creation_state = 'created' AND c.blocks IS NOT NULL) END
             FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND creation_state = 'created'
               AND product_id = ?4",
        )?
        .query_row(params![target.session_id, target.agent_id, read_document, product_id, check_manual_compaction], |row| {
            Ok((AgentState {
                product_id: row.get(26)?,
                status: row.get(0)?,
                parent_agent_id: row.get(9)?,
                last_outcome: row.get(10)?,
                run_id: row.get(1)?,
                step: row_sequence(row, 2)?,
                environment_notice_step: optional_count(row, 30)?,
                version: RunVersion {
                    revision: row_sequence(row, 3)?,
                    journal_seq: row_sequence(row, 4)?,
                },
                config_seq: row_sequence(row, 5)?,
                mcp_config_source: None,
                context_used: optional_count(row, 8)?,
                model_metrics: row.get(31)?,
                open_model_seq: None,
                last_step_end_seq: None,
                open_model_outcome: row.get(11)?,
                open_tools: row.get(12)?,
                pending_manual_compaction: row.get(13)?,
                document: AgentDocumentSource::read(row)?,
                masks: masks.clone(),
            }, row.get::<_, Option<i64>>(6)?, row.get::<_, Option<i64>>(7)?,
                row.get::<_, Option<i64>>(28)?))
        })
        .optional()?
        .ok_or(StoreError::AgentNotFound)?;
    let check_seq = |value: Option<i64>| -> Result<Option<u64>, StoreError> {
        value
            .map(|seq| {
                u64::try_from(seq)
                    .ok()
                    .filter(|seq| *seq > 0 && *seq <= state.version.journal_seq)
                    .ok_or(StoreError::InconsistentState)
            })
            .transpose()
    };
    if state.version.journal_seq == 0 || state.config_seq > state.version.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    let mcp_config_source = check_seq(mcp_config_source)?.and_then(NonZeroU64::new);
    if mcp_config_source.is_some_and(|source| source.get() > state.config_seq) {
        return Err(StoreError::InconsistentState);
    }
    Ok(AgentState {
        open_model_seq: check_seq(model_seq)?,
        last_step_end_seq: check_seq(end_seq)?,
        mcp_config_source,
        ..state
    })
}

fn verify_idle_position(
    transaction: &Transaction<'_>,
    session_id: &str,
    state: &AgentState,
) -> Result<(), StoreError> {
    // The session begins with the main agent's creation. A child can only
    // become created at a later position in the same sequence.
    if state.parent_agent_id.is_some() && state.version.journal_seq <= 1 {
        return Err(StoreError::AgentNotFound);
    }
    let session_head: i64 = transaction.prepare_cached(
        "SELECT journal_head FROM view_agent
         WHERE product_id = ?1 AND session_id = ?2
           AND parent_agent_id IS NULL AND creation_state = 'created'",
    )?.query_row(params![state.product_id, session_id], |row| row.get::<_, Option<i64>>(0))
        .optional()?.flatten().ok_or(StoreError::InconsistentState)?;
    if session_head < sql_sequence(state.version.journal_seq)? {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn require_unused_run_id(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    run_id: &str,
) -> Result<(), StoreError> {
    let used = transaction.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM run_identity
                        WHERE product_id = ?1 AND session_id = ?2 AND run_id = ?3)",
    )?.query_row(params![product_id, session_id, run_id], |row| row.get::<_, bool>(0))?;
    if used {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

pub(super) fn register_run_id(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    run_id: &str,
) -> Result<(), StoreError> {
    let inserted = transaction.prepare_cached(
        "INSERT INTO run_identity (product_id, session_id, run_id) VALUES (?1, ?2, ?3)
         ON CONFLICT (product_id, session_id, run_id) DO NOTHING",
    )?.execute(params![product_id, session_id, run_id])?;
    if inserted == 0 {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

/// The shared active-Run guard (`store::run::require_active_run`).
pub(super) fn require_active(state: &AgentState, run_id: &str) -> Result<(), StoreError> {
    crate::store::run::require_active_run(&state.status, state.run_id.as_deref(), run_id)
}

impl AgentState {
    /// Decode the open step from the columns read with this state. This is the
    /// only source of the open step: the same statement read all three columns,
    /// so nothing in the transaction can have changed them in between.
    pub(super) fn open_pointers(&self) -> Result<Option<OpenPointers>, StoreError> {
        crate::store::run::decode_open_pointers(
            self.open_model_seq,
            self.open_model_outcome.as_deref(),
            self.open_tools.as_deref(),
            self.step,
            self.version.journal_seq,
        )
    }
}

fn read_last_model_transport(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
) -> Result<Option<Value>, StoreError> {
    let content: Option<String> = transaction
        .prepare_cached(
            "SELECT last_model_transport FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
        )?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| {
            row.get(0)
        })?;
    decode_last_model_transport(run_id, content.as_deref())
}

fn sample_run_clock(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
) -> Result<(f64, f64, bool), StoreError> {
    let (now, started_at, empty): (f64, Option<f64>, bool) = transaction.prepare_cached(concat!(
        "SELECT unixepoch('subsec'), a.started_at, ",
        crate::store::run::empty_archive_directory_sql!(),
        " FROM view_agent AS a WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
    ))?.query_row(params![target.session_id, target.agent_id, product_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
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
    /// Declared protocol generation of the inbox row. 1 is the legacy `/v1`
    /// contract; 2 is a next-generation product input, whose configuration is
    /// resolved by `catalog_config::resolve` when it is read.
    input_format: i64,
}

fn require_boundary(state: &AgentState, run_id: &str, step: u64) -> Result<(), StoreError> {
    require_active(state, run_id)?;
    if state.open_model_seq.is_some() || state.step != step {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

/// The pending rows a start hook may see. A refused row will never be read,
/// so it is not offered; the refusal itself is what the hook would veto.
fn boundary_messages(inputs: &[InboxInput]) -> Result<Vec<BoundaryMessage>, StoreError> {
    inputs.iter().filter(|input| refusal(input).is_none()).map(|input| Ok(BoundaryMessage {
        arrival: input.arrival, kind: InternalInboxKind::from_stored(&input.kind)?.as_str(),
        source_key: input.source_key.clone(), title: input.title.clone(),
        body: if is_pending_compaction(input) { String::new() } else { input.body.clone() },
        product_input: (input.kind == USER_MESSAGE && input.origin.is_none())
            .then(|| crate::store::run::BoundaryProductInput::from_inbox(
                &input.request_id, input.input_format, input.compaction_intent, &input.body,
            )).transpose()?,
    })).collect()
}

fn boundary_snapshot(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str, run: &str, step: u64, inputs: &[InboxInput],
    hook_states: Option<BTreeMap<String, Map<String, Value>>>,
) -> Result<BoundarySnapshot, StoreError> {
    let compacted = tx.prepare_cached(
        "SELECT compaction_seq > input_seq FROM hook_boundary_position
         WHERE session_id=?1 AND agent_id=?2 AND product_id=?3",
    )?.query_row(params![target.session_id, target.agent_id, product_id], |row| row.get::<_, bool>(0))
        .optional()?
        .unwrap_or(false);
    let seen_sources = tx.prepare_cached(
        "SELECT source_key FROM run_source_identity WHERE session_id=?1 AND agent_id=?2 AND run_id=?3 AND step=?4
         AND product_id=?5 AND kind IN ('input.received', 'hook.applied')",
    )?.query_map(params![target.session_id, target.agent_id, run, sql_sequence(step)?, product_id], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(BoundarySnapshot {
        pending: boundary_messages(inputs)?, seen_sources, compacted,
        hook_states: match hook_states {
            Some(states) => states,
            None => read_hook_states(tx, product_id, target)?,
        },
    })
}

/// HK-15: every synchronous hook state this agent has committed, by handler id.
///
/// Read from the committed tool-state view only: the next callback's
/// `state_reads` are answered here and never by a Journal re-read. The range
/// is the prefix's own key span (`hook:` up to the next prefix), so the
/// primary key serves it and a look-alike such as `hooked` is excluded by the
/// scan itself; the prefix is then stripped in one place. A stored value that
/// is not an object fails the read rather than being skipped: the view is the
/// authority and a key under this prefix is a handler's whole state.
fn read_hook_states(
    tx: &Transaction<'_>, product_id: &str, target: Target<'_>,
) -> Result<BTreeMap<String, Map<String, Value>>, StoreError> {
    // The least key above every `hook:` key: the prefix followed by the
    // highest scalar SQLite compares greater than any text continuation.
    let after_prefix = format!("{HOOK_STATE_PREFIX}\u{10FFFF}");
    let mut statement = tx.prepare_cached(
        "SELECT key, value FROM view_tool_state
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND key >= ?4 AND key < ?5
         ORDER BY key",
    )?;
    let rows = statement.query_map(
        params![product_id, target.session_id, target.agent_id, HOOK_STATE_PREFIX, after_prefix],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )?;
    let mut states = BTreeMap::new();
    for row in rows {
        let (key, value) = row?;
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
/// written, including as an explicit `null` (a clear): the caller has already
/// refused a draft without one, so no row without the field can exist here.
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

/// HK-15: write the batch's adopted state updates after its inputs.
///
/// Each answer takes one `hook.applied` Journal row under the Run, step and
/// revision of the inputs it rode in with. Its `source_key` ends in `:applied`
/// so it never collides with the injection's inbox row (`hook:{id}:{run}:{point}`,
/// HK-10) and each registers its own run-source identity. The Journal trigger
/// records that identity (V-26), which is what the caller consulted to drop
/// the answers a replayed boundary already committed; nothing here checks
/// again, so the write path has one source of truth for "already committed".
///
/// The caller has refused every draft without a state replacement, so each row
/// and its view change are written together or not at all.
fn append_hook_applied(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str, run_id: &str, point: &str, step: u64,
    answers: &[&HookAppliedDraft], revision: u64, occurred_at: f64, receipt: &mut StepIntake,
) -> Result<(), StoreError> {
    for answer in answers {
        let source_key = answer.applied_source_key(run_id, point);
        let state = answer.state.as_ref().ok_or(StoreError::RequestConflict)?;
        let content = hook_applied_content(answer, state);
        append_fact(tx, target, product_id, Some(run_id), next_seq(&mut receipt.version)?, revision, occurred_at, Fact {
            kind: "hook.applied", source_key: Some(&source_key), step: Some(step),
            content: &content, delivery_digest: None,
            format_version: JOURNAL_FORMAT_VERSION,
        })?;
        // The in-memory increment Runtime applies to its committed view: the
        // same replacement (or clear) the transaction just wrote.
        receipt.tool_state.push(crate::store::tool_state::hook_state_change(
            &answer.hook_id, state, run_id, step,
        )?);
    }
    Ok(())
}

fn append_hook_inputs(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str, run_id: &str,
    inputs: &mut Vec<InboxInput>, intake: &BoundaryIntake,
) -> Result<(), StoreError> {
    if intake.injections.is_empty() {
        return Ok(());
    }
    for injection in &intake.injections {
        let inserted = tx.prepare_cached(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, hook_run_id, product_id)
             SELECT ?1, ?2, ?3, 'system_notice', ?4, ?5, 0, '{}', ?3, '{}', ?6, ?7
             WHERE NOT EXISTS (SELECT 1 FROM run_source_identity
                 WHERE session_id=?1 AND agent_id=?2 AND source_key=?3 AND product_id=?7)
             ON CONFLICT(product_id, session_id, agent_id, source_key) DO NOTHING RETURNING arrival, received_at",
        )?.query_row(params![target.session_id, target.agent_id, injection.source_key, injection.title, injection.body, run_id, product_id], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?))
        }).optional()?;
        let Some((arrival, received_at)) = inserted else { continue };
        inputs.push(InboxInput {
            arrival, source_key: injection.source_key.clone(), title: injection.title.clone(), body: injection.body.clone(),
            requested_wake: false, config: "{}".into(), request_id: injection.source_key.clone(), source_principal: "{}".into(),
            metadata: None, received_at, attachments: None, compaction_intent: false, into_model_input: true,
            kind: "system_notice".into(), origin: None, can_start: false,
            input_format: crate::store::admission::INTERNAL_INPUT_FORMAT,
        });
    }
    Ok(())
}

fn read_inputs(transaction: &Transaction<'_>, target: Target<'_>, state: &AgentState) -> Result<Vec<InboxInput>, StoreError> {
    read_selected_inputs(transaction, target, state, false)
}

pub(super) fn consume_manual_compaction(
    transaction: &Transaction<'_>, target: Target<'_>, run_id: &str, state: &AgentState,
    guard: &RunWriteGuard,
) -> Result<StepIntake, StoreError> {
    let inputs = read_selected_inputs(transaction, target, state, true)?;
    consume(transaction, target, Some(run_id), state, &inputs, None, guard, |_| true, None)
}

fn read_selected_inputs(
    transaction: &Transaction<'_>, target: Target<'_>, state: &AgentState, manual_only: bool,
) -> Result<Vec<InboxInput>, StoreError> {
    macro_rules! inbox_query {
        ($filter:literal) => { concat!(
            "SELECT i.arrival, i.source_key, i.title, i.body, coalesce(i.requested_wake, i.wake), i.config,
                    i.request_id, i.source_principal, i.metadata, i.received_at, i.attachments,
                    i.compaction_intent, i.into_model_input, i.kind, i.origin, ", idle_wake_input!("?3"),
                    ", i.input_format
            FROM inbox AS i
               WHERE i.session_id = ?1 AND i.agent_id = ?2 AND i.product_id = ?4
                 AND (", $filter, ") ORDER BY i.arrival",
        ) };
    }
    // HK-14: the current run's own hook notices (veto rows) are read by the next
    // ordinary intake; notices owned by any other run stay untouched (IB-03).
    let sql = if manual_only {
        inbox_query!("i.kind = 'user_message' AND i.compaction_intent = 1")
    } else {
        inbox_query!("i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
            OR (i.kind = 'system_notice' AND i.hook_run_id IS NOT NULL AND i.hook_run_id
                = (SELECT v.run_id FROM view_agent AS v
                   WHERE v.session_id = i.session_id AND v.agent_id = i.agent_id AND v.product_id = i.product_id))")
    };
    let mut inputs = transaction.prepare_cached(sql)?
        .query_map(params![target.session_id, target.agent_id, state.last_outcome, state.product_id], |row| {
            Ok(InboxInput {
                arrival: row.get(0)?, source_key: row.get(1)?, title: row.get(2)?, body: row.get(3)?,
                requested_wake: row.get(4)?, config: row.get(5)?, request_id: row.get(6)?,
                source_principal: row.get(7)?, metadata: row.get(8)?, received_at: row.get(9)?,
                attachments: row.get(10)?, compaction_intent: row.get(11)?, into_model_input: row.get(12)?,
                kind: row.get(13)?, origin: row.get(14)?, can_start: row.get(15)?, input_format: row.get(16)?,
            })
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
    pending_before_next_compaction(&mut inputs, |input| (input.input_format, input.compaction_intent));
    Ok(inputs)
}

struct RunStart<'a> {
    arrival: i64,
    title: &'a str,
    request_id: &'a str,
    kind: &'a str,
}

/// Intake of one batch. `run_id` is the Run the batch belongs to; it is `None`
/// only when nothing eligible can name a Run (a batch of refusals read while
/// the agent is idle). `eligible` selects the rows this call may read; the
/// rest stay in the inbox untouched.
///
/// `applied` is HK-15's boundary: `(answers, read point, step)`. Each answer
/// becomes one `hook.applied` row after every `input.received` of this batch.
fn consume(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    run_id: Option<&str>,
    state: &AgentState,
    inputs: &[InboxInput],
    start: Option<RunStart<'_>>,
    guard: &RunWriteGuard,
    eligible: impl Fn(&InboxInput) -> bool,
    applied: Option<(&[HookAppliedDraft], &str, u64)>,
) -> Result<StepIntake, StoreError> {
    let inputs: Vec<&InboxInput> = inputs.iter().filter(|input| eligible(input)).collect();
    let inputs = inputs.as_slice();
    // HK-15: validate every adopted answer before the first write, so an
    // invalid one leaves the transaction with nothing to roll back but the
    // claim itself. A state row names a Run and its read point; an idle batch
    // has neither, so it can carry none.
    let applied = applied.map(|(answers, point, step)| -> Result<_, StoreError> {
        let run_id = run_id.ok_or(StoreError::RequestConflict)?;
        let mut seen = HashSet::new();
        for answer in answers {
            answer.validate()?;
            if !seen.insert(answer.hook_id.as_str()) {
                return Err(StoreError::RequestConflict);
            }
        }
        // A replayed boundary finds the rows it already committed. They are
        // dropped here, before anything is reserved or written, so the replay
        // of a fully committed boundary reports no change at all (IB-03, V-26):
        // no reserved position, no revision, no increment for Runtime.
        let mut pending = Vec::with_capacity(answers.len());
        for answer in answers {
            let source_key = answer.applied_source_key(run_id, point);
            let committed = transaction.prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM run_source_identity
                 WHERE session_id = ?1 AND agent_id = ?2 AND source_key = ?3 AND product_id = ?4)",
            )?.query_row(params![target.session_id, target.agent_id, source_key, &state.product_id], |row| row.get::<_, bool>(0))?;
            if !committed {
                pending.push(answer);
            }
        }
        Ok((pending, run_id, point, step))
    }).transpose()?;
    let mut receipt = StepIntake::unchanged(state.version, state.config_seq, state.context_used);
    let applied_count = applied.as_ref().map_or(0, |(answers, ..)| answers.len());
    if inputs.is_empty() && applied_count == 0 {
        return Ok(receipt);
    }
    let mut config = read_config(transaction, target, &state.product_id)?;
    let prior_labels = state.parent_agent_id.is_none()
        .then(|| crate::store::observe::subagent_labels(config.as_ref()));
    if config.is_some() != (state.config_seq != 0) {
        return Err(StoreError::InconsistentState);
    }
    let occurred_at = transaction.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?;
    let revision = state.version.revision.checked_add(1).ok_or(StoreError::InconsistentState)?;
    let starting = start.is_some();
    // Every row of this batch takes one reserved position: the Run start, the
    // inputs, then one `hook.applied` per adopted state update (HK-15).
    receipt.version.journal_seq = super::session_sequence::reserve(
        transaction, &state.product_id, target.session_id, state.version.journal_seq,
        inputs.len() + applied_count + usize::from(starting),
    )?;
    let step = if let Some(start) = start {
        begin_intake_run(transaction, target, &state.product_id,
            run_id.ok_or(StoreError::InconsistentState)?, &start, inputs, &mut receipt, revision, occurred_at)?;
        0
    } else {
        state.step
    };
    // M-11 reuses the same fact: `starting` says whether this batch opened the
    // Run, so after this point the flag follows it instead of `start`.
    let mid_run_batch = !starting;
    receipt.messages.reserve(inputs.len());
    receipt.message_coordinates.reserve(inputs.len());

    // BEGIN IMMEDIATE serializes selection, deletion, and the CF-21 config chain.
    let mut delete = transaction.prepare_cached(
        "DELETE FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND arrival = ?3 AND product_id = ?4",
    )?;
    let mut last_config = None;
    let mut mcp_config_source = state.mcp_config_source;
    let mut permission_metadata = None;
    // The Runtime view of the last input that changed the configuration. It is
    // the persisted declaration itself, until a next-generation input derives one.
    let mut runtime = None;
    // The Runtime view in force before the input being read. V-19 compares two
    // such views, never two declarations: a declaration keeps the model and the
    // system prompt under `agent`/`models`, so comparing declarations would
    // never notice a changed request basis.
    let mut previous_runtime = runtime_config(config.as_ref())?;
    for input in inputs {
        if delete.execute(params![target.session_id, target.agent_id, input.arrival, state.product_id])? != 1 {
            return Err(StoreError::InconsistentState);
        }
        // A next-generation input whose configuration cannot be applied is
        // refused here, in the transaction that removes it. The refusal stands
        // on its own: no Run, no step, no message and no configuration change.
        if let Some(reason) = refusal_on(input, config.as_ref()) {
            append_fact(transaction, target, &state.product_id, None, next_seq(&mut receipt.version)?, revision, occurred_at, Fact {
                kind: "input.rejected", source_key: Some(&input.source_key), step: None,
                content: &rejected_content(input, reason), delivery_digest: None,
                format_version: JOURNAL_FORMAT_VERSION,
            })?;
            continue;
        }
        if run_id.is_none() && !is_config_update(input) {
            return Err(StoreError::InconsistentState);
        }
        let mut prepared = prepare_input(input, run_id.unwrap_or_default(), state.parent_agent_id.as_deref(), config.as_ref(), guard, mid_run_batch)?;
        let seq = next_seq(&mut receipt.version)?;
        let format_version = if is_patch(input) {
            crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION
        } else {
            JOURNAL_FORMAT_VERSION
        };
        append_fact(transaction, target, &state.product_id, run_id, seq, revision, occurred_at, Fact {
            kind: "input.received", source_key: Some(&input.source_key), step: run_id.map(|_| step),
            content: &prepared.content, delivery_digest: prepared.digest.as_deref(),
            format_version,
        })?;
        if !prepared.tool_state_update.is_empty() {
            let run_id = run_id.ok_or(StoreError::InconsistentState)?;
            receipt.tool_state.extend(crate::store::tool_state::tool_state_changes(
                &prepared.tool_state_update, run_id, step,
            ));
        }
        let enters_context = input.into_model_input && (input.kind != USER_MESSAGE
            || !input.body.is_empty() || input.attachments.is_some());
        // The view this input leaves in force: its own derived view when it
        // changed the configuration, otherwise the one it found in force.
        let effective_runtime = match prepared.effective.as_ref() {
            Some(declaration) => Some(prepared.runtime.clone().unwrap_or_else(|| declaration.clone())),
            None => previous_runtime.clone(),
        };
        if let Some(effective) = effective_runtime.as_ref() {
            receipt.context_used = intake_usage(receipt.context_used, previous_runtime.as_ref(), effective,
                enters_context.then_some(&prepared.message));
        }
        previous_runtime = effective_runtime;
        if enters_context {
            crate::store::commit::projection::stamp_context_message(&mut prepared.message, occurred_at);
            insert_context(transaction, target.session_id, target.agent_id, &state.product_id, seq,
                &format!("ctx:{seq}:0"), &prepared.message)?;
            receipt.message_coordinates.push(ContextCoordinate { seq, idx: 0 });
            receipt.messages.push(prepared.message);
        }
        if input.compaction_intent {
            record_compaction_input(
                transaction, target, &state.product_id, run_id.ok_or(StoreError::InconsistentState)?,
                seq, &prepared.content, format_version,
            )?;
            receipt.intent_through = Some(seq);
        }
        if let Some(full) = prepared.effective {
            mcp_config_source = catalogue_source_after(
                mcp_config_source,
                config.as_ref().and_then(|fields| fields.get("mcps")),
                full.get("mcps"),
                NonZeroU64::new(seq).filter(|_| is_patch(input)).map(|seq| (seq, prepared.content.len())),
            );
            receipt.config_seq = seq;
            runtime = Some(prepared.runtime.unwrap_or_else(|| full.clone()));
            config = Some(full);
            last_config = Some(input);
        }
        if prepared.update_permissions {
            permission_metadata = input.metadata.as_deref();
        }
    }
    // HK-15: the adopted state updates follow every `input.received` of this
    // batch, in handler declaration order, in the same transaction and at the
    // same revision and time as the inputs they rode in with. Every answer
    // here is one this transaction has yet to commit.
    if let Some((answers, run_id, point, step)) = applied.as_ref() {
        append_hook_applied(transaction, target, &state.product_id, run_id, *point, *step, answers,
            revision, occurred_at, &mut receipt)?;
    }
    super::tool_state::apply(transaction, &state.product_id, target.session_id, target.agent_id, &receipt.tool_state)?;
    let encoded_config = last_config
        .filter(|input| {
            next_generation(input)
                || is_patch(input)
                || input.origin.is_some()
                || config
                    .as_ref()
                    .is_some_and(|c| c.contains_key(crate::store::workspace::STATE))
        })
        .and_then(|_| config.as_ref())
        .map(crate::store::journal::canonical_object);
    let config_text = encoded_config.as_deref().or_else(|| last_config.map(|input| input.config.as_str()));
    receipt.version.revision = transaction.prepare_cached(
        "UPDATE view_agent SET config = coalesce(?3, config), config_seq = ?4,
           config_request_id = CASE WHEN ?3 IS NULL THEN config_request_id ELSE ?5 END,
           config_occurred_at = CASE WHEN ?3 IS NULL THEN config_occurred_at ELSE ?6 END,
           source_principal = CASE WHEN ?3 IS NULL THEN source_principal ELSE ?7 END,
           folded_through = ?10,
           metadata = CASE WHEN ?11 IS NULL THEN metadata ELSE json_set(coalesce(metadata, '{}'),
               '$.permission_policy', json_extract(?11, '$.permission_policy'),
               '$.permission_fragment', json_extract(?11, '$.permission_fragment')) END,
           compaction_intent_seq = coalesce(?8, compaction_intent_seq), context_used = ?9,
           config_sources = CASE
               WHEN NOT ?13 THEN config_sources
               WHEN ?14 IS NULL THEN json_remove(config_sources, '$.mcps')
               ELSE json_set(config_sources, '$.mcps', ?14)
           END,
           rev = rev + 1, agent_rev = rev + 1, inbox_rev = rev + 1
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?12 RETURNING rev",
    )?.query_row(params![
        target.session_id, target.agent_id, config_text, sql_sequence(receipt.config_seq)?,
        last_config.map(|input| input.request_id.as_str()), occurred_at,
        last_config.map(|input| input.source_principal.as_str()),
        receipt.intent_through.map(sql_sequence).transpose()?,
        receipt.context_used.map(sql_sequence).transpose()?,
        sql_sequence(receipt.version.journal_seq)?, permission_metadata, state.product_id,
        mcp_config_source != state.mcp_config_source,
        mcp_config_source.map(|seq| sql_sequence(seq.get())).transpose()?,
    ], |row| row_sequence(row, 0))?;
    // SV-10: a subagent's intake changed its agent-state document (it started or
    // resumed a Run, and may carry new input), so the parent's revision rises in the
    // same transaction. A main agent has no parent to tell.
    if let Some(parent) = state.parent_agent_id.as_deref() {
        let (_, revision) = raise(transaction, &state.product_id, target.session_id, target.agent_id, parent)?;
        receipt.parent_revision = Some(crate::store::observe::docs::ParentRevision {
            agent_id: parent.to_owned(), revision,
        });
    } else if let Some(prior_labels) = prior_labels
        && last_config.is_some()
        && let changed = crate::store::observe::changed_subagent_labels(&prior_labels, config.as_ref())
        && !changed.is_empty()
    {
        let changed = serde_json::to_string(&changed).map_err(|_| StoreError::InconsistentState)?;
        transaction.prepare_cached(
            "UPDATE view_agent SET subagent_change_rev = ?4
             WHERE product_id = ?1 AND session_id = ?2 AND parent_agent_id = ?3
               AND definition_name IN (SELECT value FROM json_each(?5))",
        )?.execute(params![state.product_id, target.session_id, target.agent_id,
            sql_sequence(receipt.version.revision)?, changed])?;
    }
    if let Some(runtime) = runtime {
        receipt.config = Some(runtime);
    } else if starting {
        // A Mailbox input may wake a new Run without changing its configuration.
        receipt.config = runtime_config(config.as_ref())?;
    }
    Ok(receipt)
}

fn begin_intake_run(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str, run_id: &str, start: &RunStart<'_>,
    inputs: &[&InboxInput], receipt: &mut StepIntake, revision: u64, occurred_at: f64,
) -> Result<(), StoreError> {
    register_run_id(tx, product_id, target.session_id, run_id)?;
    let purpose = if inputs.iter().filter(|input| input.kind != "system_notice" && !is_config_update(input)).all(|input| input.compaction_intent) { RunPurpose::CompactionOnly }
        else { RunPurpose::Normal };
    let seq = next_seq(&mut receipt.version)?;
    let trigger_input_seq = crate::store::run::trigger_input_seq(seq, inputs.iter().map(|input| input.arrival), start.arrival)?;
    let content = json!({ "title": start.title, "purpose": purpose, "trigger_input_seq": trigger_input_seq,
        "trigger": { "kind": start.kind, "request_id": start.request_id } }).to_string();
    append_fact(tx, target, product_id, Some(run_id), seq, revision, occurred_at, Fact {
        kind: "run.started", source_key: None, step: None, content: &content, delivery_digest: None,
        format_version: JOURNAL_FORMAT_VERSION,
    })?;
    let updated = tx.execute(
        "UPDATE view_agent SET status = 'running', run_id = ?3, step = 0,
                               environment_notice_step = NULL,
                               open_model_seq = NULL, open_model_outcome = NULL,
                               open_tools = NULL, tool_sources = NULL,
                               last_step_end_seq = NULL, last_model_transport = NULL,
                               last_title = ?4, subagent_result = NULL, answer_seq = NULL, started_at = ?5,
                               first_round_started_at = CASE WHEN parent_agent_id IS NOT NULL
                                   THEN coalesce(first_round_started_at, ?5) END,
                               dispatch_run = CASE
                                   WHEN json_extract(dispatch_run, '$.trigger_request_id') = ?8
                                    AND json_extract(dispatch_run, '$.run_id') IS NULL
                                   THEN json_set(dispatch_run, '$.run_id', ?3, '$.started_at', ?5)
                                   ELSE dispatch_run END,
                               finished_at = NULL, last_outcome = NULL, last_reason = NULL,
                               run_purpose = ?6, compaction_count = 0, compaction_intent_seq = NULL,
                               reactive_overflow_step = NULL, reactive_compaction_outcome = NULL
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?7",
        params![target.session_id, target.agent_id, run_id, start.title, occurred_at,
            purpose.as_str(), product_id, start.request_id],
    )?;
    if updated != 1 { return Err(StoreError::InconsistentState); }
    Ok(())
}

struct PreparedInput {
    tool_state_update: Map<String, Value>,
    /// The complete configuration declaration this input leaves persisted.
    effective: Option<Map<String, Value>>,
    /// The Runtime view derived from `effective` by the next-generation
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

/// Whether this inbox row is a next-generation `config_patch`: its `config`
/// is the patch body, composed onto the committed view when the row is read.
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

/// A declaration without the engine's own `__input_format` marker, which
/// is bookkeeping and never part of the diffed configuration.
fn strip_marker(mut declaration: Map<String, Value>) -> Map<String, Value> {
    declaration.remove(crate::store::admission::CONFIG_INPUT_FORMAT);
    declaration.remove(crate::store::workspace::STATE);
    declaration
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

/// The composed candidate of a `config_patch` row: the patch applied onto
/// `current`, or onto an empty baseline when nothing is committed yet
/// (`journal.md`: the first configuration is diffed against an empty one).
/// `Err` is a baseline dependent refusal: a removal path that crosses an
/// existing array, scalar or envelope.
fn patch_candidate(
    input: &InboxInput,
    current: Option<&Map<String, Value>>,
) -> Result<Result<Map<String, Value>, &'static str>, StoreError> {
    let patch = decode_config(&input.config)?;
    let empty = Map::new();
    let base = current.unwrap_or(&empty);
    // `apply` re-runs the entry rules, so a row that bypassed them is still
    // refused here rather than composed.
    Ok(crate::store::config_patch::apply_input(base, &patch))
}

/// The public, safe reason a next-generation input cannot be applied, or `None`
/// when it can. The reason is a compile-time string from the resolver, so it
/// names a field and never carries a configuration value or a credential.
///
/// Baseline free on purpose, so the waking selection can use it: a
/// `config_patch` row is judged here only by its own request-local rules.
/// Whether it composes is decided in the intake transaction, where the
/// baseline is locked ([`refusal_on`]).
fn refusal(input: &InboxInput) -> Option<&'static str> {
    if is_patch(input) {
        return decode_config(&input.config)
            .ok()
            .and_then(|patch| crate::store::config_patch::validate_entry(&patch).err())
            .map(|_| "config_patch: invalid patch");
    }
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

/// [`refusal`] with the committed configuration in hand. A `config_patch`
/// row is composed here and the composed candidate goes through the same
/// resolver a complete declaration does; everything else is [`refusal`].
fn refusal_on(input: &InboxInput, current: Option<&Map<String, Value>>) -> Option<&'static str> {
    if uses_inherited_config(input) && current.is_none() {
        return Some("config: no effective configuration");
    }
    if !is_patch(input) {
        return refusal(input);
    }
    match patch_candidate(input, current) {
        Ok(Ok(candidate)) => crate::store::catalog_config::resolve(&candidate).err(),
        Ok(Err(reason)) => Some(reason),
        Err(_) => Some("config_patch: expected an object"),
    }
}

/// `journal-core-fields.md#input.rejected`. The refusal is recorded with the
/// identity the caller already holds (`request_id`, `received_at`) and a safe
/// reason; the declared configuration and the body stay out of it.
fn rejected_content(input: &InboxInput, reason: &'static str) -> String {
    json!({
        "request_id": input.request_id,
        "received_at": input.received_at,
        "kind": if is_config_update(input) { "config_update" } else if is_pending_compaction(input) { "compact" } else { "message" },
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

fn prepare_input(input: &InboxInput, run_id: &str, parent: Option<&str>, current: Option<&Map<String, Value>>, guard: &RunWriteGuard, mid_run: bool)
    -> Result<PreparedInput, StoreError>
{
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
            // M-11. Stamp before the content encodes the message, so the
            // journal fact and the context view carry the same declaration.
            if mid_run {
                mark_mid_run(&mut message);
            }
            let content = plain.encode_received(&message, None, input.compaction_intent, input.into_model_input)?;
            (message, content)
        };
        return Ok(PreparedInput {
            effective: None, runtime: None, content, message, digest: None, update_permissions: false, tool_state_update: Map::new(),
        });
    }
    if input.kind == USER_MESSAGE && input.origin.is_none() {
        let patch_row = is_patch(input);
        let mut full = if patch_row {
            // Composed onto the committed view; `refusal_on` has already
            // vetted the composition, so this cannot fail here.
            match patch_candidate(input, current) {
                Ok(Ok(full)) => full,
                _ => return Err(StoreError::InconsistentState),
            }
        } else {
            let mut full = decode_config(&input.config)?;
            full.remove(crate::store::workspace::STATE);
            full
        };
        let catalog = next_generation(input) || patch_row;
        if catalog {
            if let Some(baseline) = current {
                crate::store::config_patch::reuse_equivalent_secrets(baseline, &mut full, guard.config_secrets())?;
            }
            use crate::store::admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT};
            full.insert(CONFIG_INPUT_FORMAT.into(), Value::from(PENDING_INPUT_FORMAT));
        }
        let delta = config_delta(&full, current);
        crate::store::workspace::inherit(&mut full, current)?;
        // A patch is judged by the recursive diff of the declarations: the
        // committed view without its format marker, and the composed
        // candidate without it. Equivalent means no delta and no new source.
        let patch = if patch_row {
            let before = current.cloned().unwrap_or_default();
            let after = full.clone();
            crate::store::config_patch::diff(
                &strip_marker(before),
                &strip_marker(after),
                &crate::store::ByteEqual,
            )
            .map_err(|_| StoreError::InconsistentState)?
        } else {
            None
        };
        // Equivalent declarations still deliver the message. Only a change
        // becomes a new source for the effective configuration.
        let changed = match &patch {
            Some(_) => true,
            None if patch_row => false,
            None => !catalog || Some(&full) != current,
        };
        let runtime = if catalog && changed {
            runtime_config(Some(&full))?
        } else {
            None
        };
        let compaction = is_pending_compaction(input);
        let message = if compaction { Value::Null }
            else {
                let mut message = plain_user_message(&input.body, input.received_at, input.attachments.as_deref())?;
                // M-11. Same pre-encode stamp as the inherited-config path.
                if mid_run {
                    mark_mid_run(&mut message);
                }
                message
            };
        let plain = PlainInput {
            inbox_arrival: Some(input.arrival),
            title: &input.title, request_id: &input.request_id, wake: input.requested_wake,
            source_principal: &input.source_principal, metadata: input.metadata.as_deref(),
        };
        let patch_value = patch.as_ref().map(|patch| Value::Object(patch.clone()));
        let change = if patch_row { patch_value.as_ref() } else { changed.then_some(&delta) };
        let content = if compaction {
            plain.encode_compaction(input.received_at, &input.body, change, patch_row)?
        } else if is_config_update(input) {
            plain.encode_config_update(input.received_at, change, patch_row)?
        } else if patch_row {
            plain.encode_patch_received(
                &message,
                patch_value.as_ref(),
                input.compaction_intent,
                input.into_model_input,
            )?
        } else {
            plain.encode_received(
                &message,
                changed.then_some(&delta),
                input.compaction_intent,
                input.into_model_input,
            )?
        };
        return Ok(PreparedInput {
            effective: changed.then_some(full),
            runtime,
            content,
            message,
            digest: None,
            update_permissions: false, tool_state_update: Map::new(),
        });
    }
    let kind = InternalInboxKind::from_stored(&input.kind)?;
    if kind == InternalInboxKind::SystemNotice {
        let (message, content) = prepare_hook_input(run_id, &input.source_key, &input.title, &input.body, input.received_at);
        return Ok(PreparedInput { effective: None, runtime: None, content, message, digest: None, update_permissions: false, tool_state_update: Map::new() });
    }
    let user = kind == InternalInboxKind::UserMessage;
    let (origin, envelope) = decode_origin(kind, input.requested_wake,
        input.origin.as_deref().ok_or(StoreError::InconsistentState)?)?;
    if user && (parent.is_none() || parent != origin.agent_id()) {
        return Err(StoreError::InconsistentState);
    }
    if input.compaction_intent || !input.into_model_input || input.attachments.is_some() {
        return Err(StoreError::InconsistentState);
    }
    let declared = user.then(|| decode_config(&input.config)).transpose()?;
    let principal = (input.source_principal != "{}").then(|| decode_config(&input.source_principal)).transpose()?.map(Value::Object);
    let metadata = input.metadata.as_deref().map(decode_config).transpose()?.map(Value::Object);
    let digest = InboxDeclaration {
        kind, request_id: &input.request_id, title: &input.title, body: &input.body, wake: input.requested_wake,
        config: declared.clone().map(Value::Object), principal: principal.clone(), metadata: metadata.clone(), origin: &envelope,
    }.digest();
    let effective = declared.map(|declared| apply_child_configuration(current, declared)).transpose()?;
    let (message, content, tool_state_update) = InternalReceived {
        inbox_arrival: input.arrival,
        kind, request_id: &input.request_id, title: &input.title, body: &input.body, wake: input.requested_wake,
        origin: &envelope, metadata: metadata.as_ref(), principal: principal.as_ref(), received_at: input.received_at, mid_run,
    }.encode(effective.as_ref())?;
    let update_permissions = user && metadata.as_ref().is_some_and(|fields| {
        matches!(fields["permission_policy"].as_str(), Some("inherit" | "custom"))
            && fields.get("permission_fragment").is_some()
    });
    Ok(PreparedInput { effective: effective.map(|config| config.full), runtime: None, content, message,
        digest: Some(digest), update_permissions, tool_state_update })
}

fn next_seq(version: &mut RunVersion) -> Result<u64, StoreError> {
    version.journal_seq = version
        .journal_seq
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    Ok(version.journal_seq)
}

fn row_sequence(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let sequence: i64 = row.get(index)?;
    u64::try_from(sequence).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, sequence))
}

fn optional_count(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(index)?.map(|value| {
        u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
    }).transpose()
}

pub(super) fn sql_sequence(sequence: u64) -> Result<i64, StoreError> {
    i64::try_from(sequence).map_err(|_| StoreError::InconsistentState)
}

struct Fact<'a> {
    kind: &'a str,
    source_key: Option<&'a str>,
    step: Option<u64>,
    content: &'a str,
    delivery_digest: Option<&'a str>,
    /// The row's own format version. Every row but a `config_patch`
    /// `input.received` is `JOURNAL_FORMAT_VERSION`; a patch row is stamped
    /// `PATCH_JOURNAL_FORMAT_VERSION` so readers parse it by version.
    format_version: i64,
}

pub(super) fn append_compaction_hook(
    tx: &Transaction<'_>, target: Target<'_>, product_id: &str, run_id: &str,
    step: u64, seq: u64, revision: u64, occurred_at: f64, row: &crate::store::commit::PreparedRow,
) -> Result<(), StoreError> {
    append_fact(tx, target, product_id, Some(run_id), seq, revision, occurred_at, Fact {
        kind: row.kind.name(), source_key: Some(&row.source_key), step: Some(step),
        content: &row.serialized, delivery_digest: None, format_version: JOURNAL_FORMAT_VERSION,
    })
}

fn append_fact(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    // The Run the fact belongs to, or `None` for a fact that stands on its
    // own (a refusal before any Run exists, or beside one).
    run_id: Option<&str>,
    seq: u64,
    revision: u64,
    occurred_at: f64,
    fact: Fact<'_>,
) -> Result<(), StoreError> {
    let written = transaction
        .prepare_cached(
            "INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key,
                              occurred_at, format_version, content, content_digest, delivery_digest, product_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )?
        .execute(params![
            target.session_id,
            target.agent_id,
            sql_sequence(seq)?,
            fact.kind,
            run_id,
            fact.step.map(sql_sequence).transpose()?,
            fact.source_key,
            occurred_at,
            fact.format_version,
            fact.content,
            content_digest(fact.content),
            fact.delivery_digest,
            product_id,
        ])?;
    if written != 1 {
        return Err(StoreError::InconsistentState);
    }
    if let Some(result) = crate::store::observe::input_result::project(fact.kind, fact.source_key, fact.content)? {
        super::input_result::record(transaction, product_id, target.session_id, target.agent_id, sql_sequence(seq)?, result)?;
    }
    project_timeline_fact(
        transaction,
        product_id,
        TimelineFact {
            session_id: target.session_id,
            agent_id: target.agent_id,
            seq,
            rev: revision,
            run_id,
            step: fact.step,
            kind: fact.kind,
            content: fact.content,
            occurred_at,
        },
        None,
    )
}

fn decode_config(config: &str) -> Result<Map<String, Value>, StoreError> {
    serde_json::from_str(config).map_err(|_| StoreError::InconsistentState)
}

fn read_config(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
) -> Result<Option<Map<String, Value>>, StoreError> {
    let raw: Option<String> = transaction
        .prepare_cached("SELECT config FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| {
            row.get(0)
        })?;
    raw.as_deref().map(decode_config).transpose()
}

pub(super) fn insert_context(
    transaction: &Transaction<'_>,
    session_id: &str,
    agent_id: &str,
    product_id: &str,
    seq: u64,
    entry_key: &str,
    message: &Value,
) -> Result<(), StoreError> {
    insert_context_at(
        transaction,
        session_id,
        agent_id,
        product_id,
        ContextCoordinate { seq, idx: 0 },
        entry_key,
        message,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn insert_context_at(
    transaction: &Transaction<'_>,
    session_id: &str,
    agent_id: &str,
    product_id: &str,
    coordinate: ContextCoordinate,
    entry_key: &str,
    message: &Value,
) -> Result<(), StoreError> {
    let inserted = transaction
        .prepare_cached(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?3, ?6, ?7)",
        )?
        .execute(params![
            session_id,
            agent_id,
            sql_sequence(coordinate.seq)?,
            sql_sequence(coordinate.idx)?,
            entry_key,
            message.to_string(),
            product_id,
        ])?;
    if inserted != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn read_context(
    transaction: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
) -> Result<(Vec<ContextCoordinate>, Vec<Value>), StoreError> {
    Ok(read_active_context(transaction, target, product_id)?
        .into_iter()
        .map(|entry| (entry.coordinate, entry.message))
        .unzip())
}

#[cfg(test)]
mod tests {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    use crate::store::{
        CreationBackground, NewSession, PreparedUserMessage, ProductSource, SessionAdmission,
        admission::{CreateSession, PendingMessage},
    };

    use super::{intake_tests::resolvable_config, *};

    #[test]
    fn warm_intake_needs_no_journal_or_context_reads() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&directory.path().join("warm.db")).unwrap();
        store
            .connection_mut()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [],
            )
            .unwrap();
        let product = ProductSource {
            product_id: "fixture",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        let SessionAdmission::Created(session) = store
            .create_session_current_prepared(
                CreateSession::current(
                    NewSession {
                        product,
                        request_id: "create",
                        main_agent_id: "a",
                        metadata: None,
                    },
                    CreationBackground::default(),
                )
                .unwrap(),
            )
            .unwrap()
        else {
            panic!("fixture should create a new session");
        };
        let config = resolvable_config();
        let input = PreparedUserMessage {
            product,
            session_id: &session,
            agent_id: "",
            request_id: "first",
            body: "already committed",
            title: None,
            config: &config,
            metadata: None,
        };
        store.submit_pending(PendingMessage::try_from(input).unwrap()).unwrap();
        let token = store
            .acquire_lease(&session, "a", "node")
            .unwrap()
            .unwrap()
            .token;
        store.connection_mut().flush_prepared_statement_cache();
        store.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. }
                if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        store
            .open_run(&session, "a", "run", &token)
            .unwrap()
            .unwrap();
        store.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
        store
            .submit_pending(
                PendingMessage::try_from(PreparedUserMessage {
                    request_id: "next",
                    body: "new input",
                    ..input
                })
                .unwrap(),
            )
            .unwrap();

        let connection = store.connection_mut();
        connection.flush_prepared_statement_cache();
        connection
            .authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read {
                    table_name: "journal" | "view_context" | "view_tool_state",
                    ..
                } if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
                AuthAction::Read {
                    table_name: "journal" | "view_context" | "view_tool_state",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))
            .unwrap();
        let intake = store.intake_step(&session, "a", "run", &token).unwrap();
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(intake.messages[0]["content"], "new input");
        let empty = store.intake_step(&session, "a", "run", &token).unwrap();
        assert!(empty.messages.is_empty());
        // A cold open does need a journal read, so the hook must reject it.
        assert!(matches!(
            store.open_run(&session, "a", "run", &token),
            Err(StoreError::Backend(_))
        ));

        use crate::store::{RunCommit, RunCommitRow, RunRowKind};

        let connection = store.connection_mut();
        connection.flush_prepared_statement_cache();
        connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "view_tool_state", .. }
            | AuthAction::Insert { table_name: "view_tool_state" }
            | AuthAction::Update { table_name: "view_tool_state", .. }
            | AuthAction::Delete { table_name: "view_tool_state" } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        // This is the normal model and Run-close batch, under a hook that
        // rejects every access to the tool state view.
        let rows = [
            (RunRowKind::StepStarted, "warm-step", json!({})),
            (RunRowKind::ModelCall, "warm-model", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":"done", "tool_calls":[]},
            })),
            (RunRowKind::StepEnded, "warm-step-end", json!({"outcome":"completed"})),
            (RunRowKind::RunEnded, "warm-end", json!({
                "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
            })),
        ].map(|(kind, key, content)| RunCommitRow {
            kind, source_key: key.into(), content: content.as_object().unwrap().clone(),
        });
        store.commit_run(RunCommit {
            product_id: "fixture",
            session_id: &session, agent_id: "a", run_id: "run", lease: &token,
            expected: empty.version, rows: &rows,
        }).unwrap();
    }

    // @proves R-06
    // The open-step columns travel with the first agent-state read. A commit
    // batch, a resumed snapshot and an authorized stop each read that row once.
    #[test]
    fn open_step_columns_are_read_with_the_agent_state() {
        use rusqlite::trace::{TraceEvent, TraceEventCodes};
        use std::sync::{Arc, Mutex};

        use crate::store::{
            RunCommit, RunCommitOutcome, RunCommitRow, RunRowKind, StopAgent, StopOutcome,
        };

        let directory = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&directory.path().join("open-state.db")).unwrap();
        store
            .connection_mut()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [],
            )
            .unwrap();
        let product = ProductSource {
            product_id: "fixture",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        let SessionAdmission::Created(session) = store
            .create_session_current_prepared(
                CreateSession::current(
                    NewSession {
                        product,
                        request_id: "create",
                        main_agent_id: "a",
                        metadata: None,
                    },
                    CreationBackground::default(),
                )
                .unwrap(),
            )
            .unwrap()
        else {
            panic!("fixture should create a new session");
        };
        let config = resolvable_config();
        store
            .submit_pending(
                PendingMessage::try_from(PreparedUserMessage {
                    product,
                    session_id: &session,
                    agent_id: "",
                    request_id: "first",
                    body: "open the run",
                    title: None,
                    config: &config,
                    metadata: None,
                })
                .unwrap(),
            )
            .unwrap();
        let token = store
            .acquire_lease(&session, "a", "node")
            .unwrap()
            .unwrap()
            .token;
        let opened = store
            .open_run(&session, "a", "run", &token)
            .unwrap()
            .unwrap();
        let row = |kind, key: &str, content: Value| RunCommitRow {
            kind,
            source_key: key.into(),
            content: content.as_object().unwrap().clone(),
        };
        let commit = |store: &mut SqliteStore, expected, rows: &[RunCommitRow]| {
            let RunCommitOutcome::Committed { version, .. } = store
                .commit_run(RunCommit {
                    product_id: "fixture",
                    session_id: &session,
                    agent_id: "a",
                    run_id: "run",
                    lease: &token,
                    expected,
                    rows,
                })
                .unwrap()
            else {
                panic!("fixture batch must commit");
            };
            version
        };
        let notice = commit(
            &mut store,
            opened.snapshot.version,
            &[row(RunRowKind::BoundaryNotice, &crate::store::environment_source_key("run", 0), json!({
                "kind": "system_notice", "source": "environment", "title": "Environment Notice",
                "messages": [{"role": "system-reminder", "kind": "workspace_init",
                    "title": "Workspace", "content": "Current workspace"}],
            }))],
        );
        store.connection_mut().execute(
            "UPDATE view_timeline SET payload = json_set(payload, '$.ended_at', 1)
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'a' AND entry_key = 'run'",
            params![product.product_id, session],
        ).unwrap();
        assert!(matches!(
            store.read_run_snapshot(Target { session_id: &session, agent_id: "a" }, "run", &token),
            Err(StoreError::InconsistentState)
        ));
        store.connection_mut().execute(
            "UPDATE view_timeline SET payload = json_remove(payload, '$.ended_at')
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'a' AND entry_key = 'run'",
            params![product.product_id, session],
        ).unwrap();
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        store.connection_mut().flush_prepared_statement_cache();
        store.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", column_name: "source_key" } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        let snapshot = store.read_run_snapshot(
            Target { session_id: &session, agent_id: "a" }, "run", &token,
        ).unwrap();
        assert!(snapshot.environment_notice_committed);
        assert!(snapshot.tool_state.is_empty());
        store.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
        // Leave a model call open so the open-step columns are non-NULL.
        let open_version = commit(
            &mut store,
            notice,
            &[
                row(RunRowKind::StepStarted, "open-step", json!({})),
                row(
                    RunRowKind::ModelCall,
                    "open-model",
                    json!({
                        "outcome": "completed", "attempts": 1, "retries": [],
                        "message": {"role": "assistant", "content": "", "tool_calls": [
                            {"id": "call", "name": "fixture", "arguments": {}}]},
                    }),
                ),
            ],
        );

        store.connection_mut().flush_prepared_statement_cache();
        store.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        let active = store.read_run_snapshot(
            Target { session_id: &session, agent_id: "a" }, "run", &token,
        ).unwrap();
        assert_eq!(active.version, open_version);
        let step = active.open_step.unwrap();
        assert_eq!(step.tools.len(), 1);
        assert!(step.completed_tools.is_empty());
        store.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();

        let statements = Arc::new(Mutex::new(Vec::new()));
        let traced = statements.clone();
        // Each statement of a point read names the open-step columns.
        store
            .connection_mut()
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = event {
                        traced.lock().unwrap().push(sql.to_owned());
                    }
                }),
            )
            .unwrap();
        // Collapse whitespace so a multi-line statement is compared as one line.
        let collapse = |sql: &str| sql.split_whitespace().collect::<Vec<_>>().join(" ");
        let take =
            |statements: &Arc<Mutex<Vec<String>>>| std::mem::take(&mut *statements.lock().unwrap());
        // The three open-step columns are read together, in the one statement
        // that also reads `open_model_seq`; nothing reads them on their own.
        let assert_open_columns_share_the_first_read = |statements: &[String]| {
            let with_seq: Vec<&String> = statements
                .iter()
                .filter(|sql| sql.contains("open_model_seq"))
                .collect();
            assert!(
                !with_seq.is_empty(),
                "the agent-state read must select open_model_seq"
            );
            for sql in &with_seq {
                assert!(
                    sql.contains("open_model_outcome") && sql.contains("open_tools"),
                    "open-step columns must travel with open_model_seq: {sql}"
                );
            }
            let lone: Vec<&String> = statements
                .iter()
                .filter(|sql| sql.starts_with("SELECT open_model_outcome, open_tools"))
                .collect();
            assert!(
                lone.is_empty(),
                "open-step columns were re-read on their own: {lone:?}"
            );
        };

        let closed = commit(
            &mut store,
            open_version,
            &[
                row(
                    RunRowKind::ToolDispatched,
                    "dispatch",
                    json!({
                        "call_id": "call", "arguments": {}, "allow_basis": {},
                    }),
                ),
                row(
                    RunRowKind::ToolEnded,
                    "ended",
                    json!({
                        "call_id": "call", "outcome": "completed",
                        "message": {"role": "tool", "tool_call_id": "call", "content": "accepted",
                                    "tool_name": "Fixture", "is_error": false},
                    }),
                ),
                row(
                    RunRowKind::StepEnded,
                    "step-end",
                    json!({"outcome": "completed"}),
                ),
            ],
        );
        // A commit batch: one agent-state read that already carries the open step.
        let traced: Vec<String> = take(&statements).iter().map(|sql| collapse(sql)).collect();
        assert_open_columns_share_the_first_read(&traced);

        // Recovery uses the current Run and step projections.
        store.connection_mut().flush_prepared_statement_cache();
        store.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        // A resumed snapshot reconstructs the same step from the same read.
        let snapshot = store
            .read_run_snapshot(
                Target {
                    session_id: &session,
                    agent_id: "a",
                },
                "run",
                &token,
            )
            .unwrap();
        // The step was closed by the batch above, so the decoded open step is empty
        // and the snapshot lands on that batch's version.
        assert!(snapshot.open_step.is_none() && snapshot.last_step_ended.is_some());
        assert!(!snapshot.environment_notice_committed);
        assert_eq!(snapshot.version, closed);
        store.connection_mut().authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
        let traced: Vec<String> = take(&statements).iter().map(|sql| collapse(sql)).collect();
        assert_open_columns_share_the_first_read(&traced);

        commit(&mut store, closed, &[
            row(RunRowKind::StepStarted, "stop-step", json!({})),
            row(RunRowKind::ModelCall, "stop-model", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "stop-call", "name": "fixture", "arguments": {}}]},
            })),
            row(RunRowKind::ToolDispatched, "stop-dispatch", json!({
                "call_id": "stop-call", "arguments": {}, "allow_basis": {},
            })),
        ]);
        take(&statements);
        store.connection_mut().flush_prepared_statement_cache();
        store.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
            // SQLite authorizes the INSERT's partial unique index as column reads.
            AuthAction::Read {
                table_name: "journal",
                column_name: "product_id" | "session_id" | "agent_id" | "source_key" | "imported",
            } => Authorization::Allow,
            AuthAction::Read { table_name: "journal", .. }
                if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        // Stop uses the same committed views while writing its terminal batch.
        let StopOutcome::Accepted { run_id, .. } = store
            .stop_agent(StopAgent {
                product,
                session_id: &session,
                agent_id: "a",
                holder: "stopper",
            })
            .unwrap()
        else {
            panic!("a running agent must accept the stop");
        };
        assert_eq!(run_id, "run");
        let traced: Vec<String> = take(&statements).iter().map(|sql| collapse(sql)).collect();
        assert_open_columns_share_the_first_read(&traced);
    }
}
