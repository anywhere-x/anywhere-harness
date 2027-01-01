use crate::store::compaction::{CompactionArchiveDirectory, CompactionArchiveEntry};
use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::store::{
    LeaseToken, RunVersion, RunWriteGuard, StepIntake, StoreError,
    archive::ArchiveFact,
    commit::{PreparedRow, projection::FoldedRow},
    compaction::{
        ActiveContextEntry, CompactionInput, CompactionOperation,
        CompactionProjection, CompactionReceipt, CompactionResult, CompactionScope, CompactionState,
        CompactionStore, ReactiveCompaction, RunPurpose,
        facts::{
            COMPACTION_KIND, CompactionFact, OwnedScope, Registration, StepBoundary, apply_outcome,
            reactive_checkpoint, validate_start,
        },
        usage::RunUsage,
    },
    journal::{JOURNAL_FORMAT_VERSION, checked_fields, content_digest},
};

use super::{
    SqliteProvider, SqliteStore,
    commit::read_open_pointers,
    database::{comparison_now, require_product_unarchived},
    observe::{TimelineFact, project_timeline_fact},
    run::{
        AgentState, Target, consume_manual_compaction, require_active, require_claim,
        sql_sequence,
    },
};

#[path = "compaction_sql.rs"]
mod context_sql;
#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;

pub(super) fn project_imported_archives(
    tx: &Transaction<'_>,
    product_id: &str,
    historical: &[ArchiveFact],
    revision: i64,
) -> Result<(), StoreError> {
    let rev = u64::try_from(revision).map_err(|_| StoreError::InconsistentState)?;
    for fact in historical.iter().filter(|fact| fact.kind == COMPACTION_KIND) {
        checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        // Historical child rows have no live agent view in the fork.
        project_timeline_fact(tx, product_id, TimelineFact {
            session_id: &fact.session_id,
            agent_id: &fact.agent_id,
            seq: u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?,
            rev,
            run_id: fact.run_id.as_deref(),
            step: fact.step.map(u64::try_from).transpose().map_err(|_| StoreError::InconsistentState)?,
            kind: COMPACTION_KIND,
            content: &fact.content,
            occurred_at: fact.occurred_at,
        }, None)?;
    }
    Ok(())
}

pub(super) fn compaction_archives(
    connection: &rusqlite::Connection,
    product_id: &str, session_id: &str, agent_id: &str, limit: usize,
) -> Result<CompactionArchiveDirectory, StoreError> {
    let (raw, usage): (Option<String>, i64) = connection.prepare_cached(
        "SELECT compaction_archives, context_archive_seq FROM view_agent
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
    )?.query_row(params![product_id, session_id, agent_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    CompactionArchiveDirectory::read(raw.as_deref(), usage, limit)
}

impl CompactionStore for SqliteProvider {
    async fn read_compaction_archives(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        _run_id: &str,
        limit: usize,
    ) -> Result<CompactionArchiveDirectory, StoreError> {
        let reservation = self.observations.reserve()?;
        let (product, session, agent) = (
            product_id.to_owned(), session_id.to_owned(), agent_id.to_owned(),
        );
        self.observations.run(reservation, move |store| {
            compaction_archives(store.connection()?, &product, &session, &agent, limit)
        }).await
    }

    async fn read_compaction_input(
        &self,
        scope: CompactionScope<'_>,
        intent_through: u64,
    ) -> Result<CompactionInput, StoreError> {
        let reservation = self.observations.reserve()?;
        let scope = OwnedScope::try_from(scope)?;
        self.observations
            .run(reservation, move |store| {
                store.read_compaction_input_prepared(&scope, intent_through)
            })
            .await
    }

    async fn begin_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        guard: RunWriteGuard,
    ) -> Result<(), StoreError> {
        let reservation = self.admissions.reserve()?;
        let scope = OwnedScope::try_from(scope)?;
        let registration = Registration::prepare(&scope, operation)?;
        self.admissions
            .run(reservation, move |store| {
                store.begin_compaction_prepared(&scope, &registration, &guard)
            })
            .await
    }

    async fn confirm_compaction_started(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> Result<bool, StoreError> {
        let reservation = self.observations.reserve()?;
        let scope = OwnedScope::try_from(scope)?;
        let registration = Registration::prepare(&scope, operation)?;
        self.observations
            .run(reservation, move |store| {
                store.confirm_compaction_started_prepared(&scope, &registration)
            })
            .await
    }

    async fn commit_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
        guard: RunWriteGuard,
    ) -> Result<CompactionReceipt, StoreError> {
        let reservation = self.admissions.reserve()?;
        let scope = OwnedScope::try_from(scope)?;
        let registration = Registration::prepare(&scope, operation)?;
        let fact = CompactionFact::prepare(operation, Some(result))?;
        self.admissions
            .run(reservation, move |store| {
                store.commit_compaction_prepared(&scope, &registration, &fact, &guard)
            })
            .await
    }

    async fn confirm_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
    ) -> Result<Option<RunVersion>, StoreError> {
        let reservation = self.observations.reserve()?;
        let scope = OwnedScope::try_from(scope)?;
        Registration::prepare(&scope, operation)?;
        let fact = CompactionFact::prepare(operation, Some(result))?;
        self.observations
            .run(reservation, move |store| {
                store.confirm_compaction_prepared(&scope, &fact)
            })
            .await
    }

    async fn intake_compaction(
        &self,
        scope: CompactionScope<'_>,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let reservation = self.admissions.reserve()?;
        let scope = OwnedScope::try_from(scope)?;
        self.admissions
            .run(reservation, move |store| {
                store.intake_compaction_prepared(&scope, &guard)
            })
            .await
    }
}


impl SqliteStore {
    fn read_compaction_input_prepared(
        &self,
        scope: &OwnedScope,
        intent_through: u64,
    ) -> Result<CompactionInput, StoreError> {
        let tx = self.connection()?.unchecked_transaction()?;
        let target = target_of(scope);
        let agent = claim(&tx, target, scope)?;
        if intent_through == 0 || intent_through > agent.version.journal_seq {
            return Err(StoreError::RequestConflict);
        }
        let current_intent = tx
            .prepare_cached(
                "SELECT compaction_intent_seq FROM view_agent
                 WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
            )?
            .query_row(
                params![scope.product_id, target.session_id, target.agent_id],
                |row| optional_unsigned(row, 0),
            )?;
        if current_intent != Some(intent_through) {
            return Err(StoreError::RequestConflict);
        }
        let input = read_projected_input(&tx, target, &scope.product_id, &scope.run_id, intent_through)?;
        tx.commit()?;
        Ok(input)
    }

    fn begin_compaction_prepared(
        &mut self,
        scope: &OwnedScope,
        wanted: &Registration,
        guard: &RunWriteGuard,
    ) -> Result<(), StoreError> {
        let target = target_of(scope);
        self.write_guarded(guard, |tx| {
            let agent = claim(tx, target, scope)?;
            let boundary = step_boundary(&agent)?;
            let state = read_compaction_state(tx, target, &agent)?;
            validate_start(
                state,
                &scope.run_id,
                scope.step,
                boundary,
                &wanted.operation,
            )?;
            if let Some(previous) = read_registration(tx, target, &agent.product_id, agent.version.journal_seq)? {
                if previous.run_id != scope.run_id {
                    return Err(StoreError::RequestConflict);
                }
                if previous.producer_token == wanted.producer_token && !previous.matches(wanted) {
                    return Err(StoreError::RequestConflict);
                }
            }
            set_registration(tx, target, &scope.lease, Some(wanted.encode()?))
        })
    }

    fn confirm_compaction_started_prepared(
        &self,
        scope: &OwnedScope,
        wanted: &Registration,
    ) -> Result<bool, StoreError> {
        let tx = self.connection()?.unchecked_transaction()?;
        let target = target_of(scope);
        let agent = claim(&tx, target, scope)?;
        let confirmed = match read_registration(&tx, target, &agent.product_id, agent.version.journal_seq)? {
            Some(actual) if actual.matches(wanted) => true,
            Some(actual) if actual.producer_token == wanted.producer_token => {
                return Err(StoreError::RequestConflict);
            }
            _ => false,
        };
        tx.commit()?;
        Ok(confirmed)
    }

    fn commit_compaction_prepared(
        &mut self,
        scope: &OwnedScope,
        wanted: &Registration,
        fact: &CompactionFact,
        guard: &RunWriteGuard,
    ) -> Result<CompactionReceipt, StoreError> {
        let target = target_of(scope);
        self.write_guarded(guard, |tx| {
            let agent = claim(tx, target, scope)?;
            let boundary = step_boundary(&agent)?;
            let state = read_compaction_state(tx, target, &agent)?;
            validate_start(
                state,
                &scope.run_id,
                scope.step,
                boundary,
                &wanted.operation,
            )?;
            let actual = read_registration(tx, target, &agent.product_id, agent.version.journal_seq)?
                .ok_or(StoreError::RequestConflict)?;
            if !actual.matches(wanted) {
                return Err(StoreError::RequestConflict);
            }
            let previous = agent.version;
            let fact = associate_input(tx, target, &agent.product_id, &scope.run_id, fact)?;
            let hooks = fact.hook_rows(scope)?;
            let version = next_version(tx, &agent.product_id, target, previous, hooks.len() + 1)?;
            let first_seq = version.journal_seq - hooks.len() as u64;
            let state = apply_outcome(state, &wanted.operation, scope.step, fact.outcome)?;
            let occurred_at = database_clock(tx)?;
            let projection = project_compaction_context(
                tx,
                target,
                &agent.product_id,
                version.journal_seq,
                occurred_at,
                &fact.content,
            )?;
            let mut tool_state = Vec::with_capacity(hooks.len());
            for (seq, (row, change)) in (first_seq..).zip(hooks) {
                super::run::append_compaction_hook(tx, target, &agent.product_id, &scope.run_id,
                    scope.step, seq, version.revision, occurred_at, &row)?;
                tool_state.push(change);
            }
            super::tool_state::apply(tx, &agent.product_id, target.session_id, target.agent_id, &tool_state)?;
            append_outcome(tx, target, &agent.product_id, &scope.run_id, version, occurred_at, &fact, Some(first_seq))?;
            record_receipt(
                tx, target, &agent.product_id, &fact.source_key, previous.journal_seq,
                version.revision, &fact.receipt_content(),
            )?;
            write_recovery(tx, target, &agent.product_id, previous, version, state, true, fact.archive_entry(occurred_at))?;
            set_registration(tx, target, &scope.lease, None)?;
            Ok(CompactionReceipt {
                previous,
                version,
                state,
                projection,
                archive: fact.archive_entry(occurred_at),
                tool_state,
            })
        })
    }

    fn confirm_compaction_prepared(
        &self,
        scope: &OwnedScope,
        fact: &CompactionFact,
    ) -> Result<Option<RunVersion>, StoreError> {
        let tx = self.connection()?.unchecked_transaction()?;
        require_product_unarchived(&tx, &scope.product_id, &scope.session_id)?;
        let found = tx
            .prepare_cached(
                "SELECT identity.run_id, identity.seq, receipt.preceding_seq, receipt.revision, receipt.result_digest
                 FROM run_source_identity AS identity LEFT JOIN compaction_receipt AS receipt
                   USING (product_id, session_id, agent_id, source_key)
                 WHERE identity.session_id = ?1 AND identity.agent_id = ?2
                   AND identity.source_key = ?3 AND identity.product_id = ?4",
            )?
            .query_row(
                params![scope.session_id, scope.agent_id, fact.source_key, scope.product_id],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        unsigned(row, 1)?,
                        optional_unsigned(row, 2)?,
                        optional_unsigned(row, 3)?,
                        row.get::<_, Option<Vec<u8>>>(4)?,
                    ))
                },
            )
            .optional()?;
        let version =
            if let Some((run, seq, preceding, revision, digest)) = found {
                let fact = associate_input(&tx, target_of(scope), &scope.product_id, &scope.run_id, fact)?;
                let expected_digest = Sha256::digest(fact.receipt_content().as_bytes());
                if run.as_deref() != Some(scope.run_id.as_str())
                    || preceding != Some(scope.expected.journal_seq)
                    || revision.is_none_or(|rev| rev <= scope.expected.revision)
                    || digest.as_deref() != Some(expected_digest.as_slice())
                {
                    return Err(StoreError::RequestConflict);
                }
                Some(RunVersion {
                    revision: revision.ok_or(StoreError::InconsistentState)?,
                    journal_seq: seq,
                })
            } else {
                None
            };
        tx.commit()?;
        Ok(version)
    }

    fn intake_compaction_prepared(
        &mut self,
        scope: &OwnedScope,
        guard: &RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let target = target_of(scope);
        // Positive empty probe. Normal tool steps never take an extra write lock
        // just to discover that no explicit manual message is pending (CP-13).
        // The step's tool ends may still ride in the Runtime's buffer (C-05):
        // settlement is enforced by the consuming write path (step_boundary),
        // not by this probe.
        if let Some(receipt) = self.probe_empty_manual_intake(scope)? {
            guard.check()?;
            return Ok(receipt);
        }
        self.write_guarded(guard, |tx| {
            let agent = claim(tx, target, scope)?;
            if step_boundary(&agent)? != StepBoundary::OpenSettled {
                return Err(StoreError::RequestConflict);
            }
            if let Some(registration) = read_registration(tx, target, &agent.product_id, agent.version.journal_seq)? {
                if registration.run_id != scope.run_id
                    || registration.producer_token == scope.lease.observation_owner()
                {
                    return Err(StoreError::RequestConflict);
                }
            }
            let receipt = consume_manual_compaction(tx, target, &scope.run_id, &agent, guard)?;
            SqliteStore::require_lease(tx, target.session_id, target.agent_id, &scope.lease)?;
            Ok(receipt)
        })
    }

    fn probe_empty_manual_intake(
        &self,
        scope: &OwnedScope,
    ) -> Result<Option<StepIntake>, StoreError> {
        Ok(self
            .connection()?
            .prepare_cached(concat!(
                "SELECT a.rev, a.folded_through, a.config_seq, a.context_used
             FROM view_agent AS a JOIN lease AS l USING (session_id, agent_id, product_id)
             WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.run_id = ?3
               AND a.creation_state = 'created' AND a.status = 'running'
               AND a.step = ?4 AND a.folded_through = ?5 AND a.rev >= ?6
               AND l.token = ?7 AND l.expires_at > ", comparison_now!(), " AND a.product_id = ?8
               AND l.compaction IS NULL
               AND a.config_seq BETWEEN 1 AND a.folded_through
               AND a.open_model_seq BETWEEN 1 AND a.folded_through
               AND a.open_model_outcome = 'completed' AND json_type(a.open_tools) = 'array'
               AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND product_id = a.product_id)
               AND NOT EXISTS (SELECT 1 FROM inbox AS i WHERE i.session_id = ?1 AND i.agent_id = ?2
                               AND i.product_id = a.product_id AND i.kind = 'user_message' AND i.compaction_intent = 1)")
            )?
            .query_row(
                params![
                    scope.session_id,
                    scope.agent_id,
                    scope.run_id,
                    sql_sequence(scope.step)?,
                    sql_sequence(scope.expected.journal_seq)?,
                    sql_sequence(scope.expected.revision)?,
                    scope.lease.0,
                    scope.product_id,
                ],
                |row| {
                    let version = RunVersion {
                        revision: unsigned(row, 0)?,
                        journal_seq: unsigned(row, 1)?,
                    };
                    Ok(StepIntake {
                        parent_revision: None,
                        previous: version,
                        version,
                        messages: Vec::new(),
                        message_coordinates: Vec::new(),
                        tool_state: Vec::new(),
                        config: None,
                        config_seq: unsigned(row, 2)?,
                        intent_through: None,
                        context_used: optional_unsigned(row, 3)?,
                    })
                },
            )
            .optional()?)
    }
}

fn target_of(scope: &OwnedScope) -> Target<'_> {
    Target {
        session_id: &scope.session_id,
        agent_id: &scope.agent_id,
    }
}

fn claim(
    tx: &Transaction<'_>,
    target: Target<'_>,
    scope: &OwnedScope,
) -> Result<AgentState, StoreError> {
    let agent = require_claim(tx, target, &scope.lease)?;
    if agent.product_id != scope.product_id {
        return Err(StoreError::Forbidden);
    }
    require_active(&agent, &scope.run_id)?;
    if agent.step != scope.step
        || agent.version.journal_seq != scope.expected.journal_seq
        || agent.version.revision < scope.expected.revision
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(agent)
}

fn step_boundary(agent: &AgentState) -> Result<StepBoundary, StoreError> {
    use crate::store::ModelCallOutcome;
    Ok(match read_open_pointers(agent)? {
        None => StepBoundary::Between,
        Some(open)
            if open.outcome == ModelCallOutcome::Completed
                && open.tools.iter().all(|tool| tool.ended.is_some()) =>
        {
            StepBoundary::OpenSettled
        }
        Some(_) => StepBoundary::OpenUnsettled,
    })
}

fn read_registration(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    high_water: u64,
) -> Result<Option<Registration>, StoreError> {
    let raw = tx
        .prepare_cached("SELECT compaction FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| {
            row.get::<_, Option<String>>(0)
        })?;
    raw.as_deref()
        .map(|value| Registration::decode(value, high_water))
        .transpose()
}

fn set_registration(
    tx: &Transaction<'_>,
    target: Target<'_>,
    lease: &LeaseToken,
    raw: Option<String>,
) -> Result<(), StoreError> {
    let updated = tx
        .prepare_cached(concat!(
            "UPDATE lease SET compaction = ?4 WHERE session_id = ?1 AND agent_id = ?2
          AND token = ?3 AND expires_at > ", comparison_now!()
            )
        )?
        .execute(params![target.session_id, target.agent_id, lease.0, raw])?;
    if updated != 1 {
        return Err(StoreError::LeaseDenied);
    }
    Ok(())
}

pub(super) fn read_compaction_state(
    tx: &Transaction<'_>,
    target: Target<'_>,
    agent: &AgentState,
) -> Result<CompactionState, StoreError> {
    let (purpose, count, intent, overflow_step, reactive, rewind_seq, context_used, context_archive_seq) = tx
        .prepare_cached(
            "SELECT run_purpose, compaction_count, compaction_intent_seq,
                reactive_overflow_step, reactive_compaction_outcome, rewind_seq, context_used, context_archive_seq
         FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
        )?
        .query_row(params![target.session_id, target.agent_id, agent.product_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                unsigned(row, 1)?,
                optional_unsigned(row, 2)?,
                optional_unsigned(row, 3)?,
                row.get::<_, Option<String>>(4)?,
                optional_unsigned(row, 5)?,
                optional_unsigned(row, 6)?,
                unsigned(row, 7)?,
            ))
        })?;
    CompactionState {
        purpose: RunPurpose::decode(&purpose)?,
        count,
        intent_through: intent,
        reactive: ReactiveCompaction::decode(overflow_step, reactive.as_deref())?,
        rewind_seq,
        context_used,
        context_archive_seq,
    }
    .checked_for_run(agent.version, agent.step, agent.open_model_seq.is_some())
}

/// Normal step commits update the same meter as the compaction receipt. The
/// provider's input shape is needed only for an actual addition to a live baseline.
pub(super) fn fold_run_usage(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    previous: Option<u64>,
    config: Option<&str>,
    rows: &[FoldedRow<'_>],
) -> Result<Option<u64>, StoreError> {
    let tail = match RunUsage::plan(previous, rows, config)? {
        RunUsage::Ready(used) => return Ok(used),
        RunUsage::NeedsModel(tail) => tail,
    };
    // Do not return adapters' credentials or extension bodies to the fold.
    let raw: String = tx
        .prepare_cached(
            "SELECT json_object(
             'provider', config ->> '$.model.provider',
             'input_types', config -> '$.model.input_types',
             'extra_body', CASE
               WHEN config ->> '$.model.provider' IN ('openai-chat', 'anthropic-messages')
                 AND json_type(config, '$.model.extra_body.messages') IS NOT NULL
               THEN json_object('messages', 1)
               WHEN config ->> '$.model.provider' = 'openai-responses'
                 AND json_type(config, '$.model.extra_body.input') IS NOT NULL
               THEN json_object('input', 1)
               ELSE json_object() END)
         FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
        )?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| {
            row.get(0)
        })?;
    tail.with_model(&raw)
}

pub(super) fn record_reactive_checkpoint(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    step: u64,
    rows: &[PreparedRow],
) -> Result<(), StoreError> {
    if !reactive_checkpoint(rows, ReactiveCompaction::None)? {
        return Ok(());
    }
    let updated = tx
        .prepare_cached(
            "UPDATE view_agent SET reactive_overflow_step = ?3
         WHERE session_id = ?1 AND agent_id = ?2 AND run_purpose = 'normal'
           AND reactive_overflow_step IS NULL AND reactive_compaction_outcome IS NULL
           AND product_id = ?4",
        )?
        .execute(params![
            target.session_id,
            target.agent_id,
            sql_sequence(step)?,
            product_id,
        ])?;
    if updated != 1 {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

fn database_clock(tx: &Transaction<'_>) -> Result<f64, StoreError> {
    Ok(tx.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?)
}

fn next_version(tx: &Transaction<'_>, product_id: &str, target: Target<'_>, previous: RunVersion, count: usize) -> Result<RunVersion, StoreError> {
    Ok(RunVersion {
        revision: previous.revision.checked_add(1).ok_or(StoreError::InconsistentState)?,
        journal_seq: super::session_sequence::reserve(tx, product_id, target.session_id, previous.journal_seq, count)? + count as u64,
    })
}

fn append_outcome(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    version: RunVersion,
    occurred_at: f64,
    fact: &CompactionFact,
    first_seq: Option<u64>,
) -> Result<(), StoreError> {
    let seq = sql_sequence(version.journal_seq)?;
    let revision = sql_sequence(version.revision)?;
    let inserted = tx.prepare_cached(
        "INSERT INTO journal (session_id, agent_id, seq, type, run_id, source_key, occurred_at,
                              format_version, content, content_digest, commit_first_seq, commit_revision, product_id)
         VALUES (?1, ?2, ?3, 'context.compaction', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT (product_id, session_id, agent_id, source_key) WHERE source_key IS NOT NULL AND imported = 0 DO NOTHING",
    )?.execute(params![target.session_id, target.agent_id, seq, run_id, fact.source_key, occurred_at,
        JOURNAL_FORMAT_VERSION, fact.serialized, fact.digest, first_seq.map(sql_sequence).transpose()?, first_seq.map(|_| revision), product_id])?;
    if inserted != 1 {
        return Err(StoreError::RequestConflict);
    }
    project_timeline_fact(
        tx,
        product_id,
        TimelineFact {
            session_id: target.session_id,
            agent_id: target.agent_id,
            seq: version.journal_seq,
            rev: version.revision,
            run_id: Some(run_id),
            step: None,
            kind: COMPACTION_KIND,
            content: &fact.serialized,
            occurred_at,
        },
        None,
    )
}

fn record_receipt(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    source_key: &str,
    preceding_seq: u64,
    revision: u64,
    content: &str,
) -> Result<(), StoreError> {
    let digest = Sha256::digest(content.as_bytes());
    tx.prepare_cached(
        "INSERT INTO compaction_receipt
            (product_id, session_id, agent_id, source_key, preceding_seq, revision, result_digest)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?.execute(params![
        product_id, target.session_id, target.agent_id, source_key,
        sql_sequence(preceding_seq)?, sql_sequence(revision)?, digest.as_slice(),
    ])?;
    Ok(())
}

pub(super) fn restore_receipts(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    facts: &[ArchiveFact],
) -> Result<(), StoreError> {
    for (index, fact) in facts.iter().enumerate() {
        if fact.imported || fact.kind != COMPACTION_KIND {
            continue;
        }
        let (first, revision) = match (fact.commit_first_seq, fact.commit_revision) {
            (None, None) => continue,
            (Some(first), Some(revision)) => (first, revision),
            _ => return Err(StoreError::InconsistentState),
        };
        if first != fact.seq || fact.step.is_some() || fact.run_id.is_none() {
            return Err(StoreError::InconsistentState);
        }
        let source_key = fact.source_key.as_deref().ok_or(StoreError::InconsistentState)?;
        let preceding = facts.get(index.checked_sub(1).ok_or(StoreError::InconsistentState)?)
            .ok_or(StoreError::InconsistentState)?;
        checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        record_receipt(
            tx, target, product_id, source_key,
            u64::try_from(preceding.seq).map_err(|_| StoreError::InconsistentState)?,
            u64::try_from(revision).map_err(|_| StoreError::InconsistentState)?,
            &fact.content,
        )?;
    }
    Ok(())
}

fn write_recovery(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    previous: RunVersion,
    version: RunVersion,
    state: CompactionState,
    publish_revision: bool,
    archive: Option<CompactionArchiveEntry>,
) -> Result<(), StoreError> {
    let archives = if let Some(entry) = archive {
        let raw: Option<String> = tx.prepare_cached(
            "SELECT compaction_archives FROM view_agent WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
        )?.query_row(params![product_id, target.session_id, target.agent_id], |row| row.get(0))?;
        CompactionArchiveDirectory::extend_stored(raw.as_deref(), version.journal_seq, entry)?
    } else {
        None
    };
    let (overflow_step, reactive) = state.reactive.columns();
    let updated = tx
        .prepare_cached(
            "UPDATE view_agent SET compaction_count = ?3, compaction_intent_seq = ?4,
                reactive_overflow_step = ?5, reactive_compaction_outcome = ?6, folded_through = ?7,
                rev = CASE WHEN ?8 THEN ?9 ELSE rev END,
                agent_rev = CASE WHEN ?8 THEN ?9 ELSE agent_rev END, context_used = ?12,
                compaction_archives = COALESCE(?14, compaction_archives)
         WHERE session_id = ?1 AND agent_id = ?2 AND folded_through = ?10 AND rev = ?11
           AND product_id = ?13",
        )?
        .execute(params![
            target.session_id,
            target.agent_id,
            sql_sequence(state.count)?,
            state.intent_through.map(sql_sequence).transpose()?,
            overflow_step.map(sql_sequence).transpose()?,
            reactive,
            sql_sequence(version.journal_seq)?,
            publish_revision,
            sql_sequence(version.revision)?,
            sql_sequence(previous.journal_seq)?,
            sql_sequence(previous.revision)?,
            state.context_used.map(sql_sequence).transpose()?,
            product_id, archives,
        ])?;
    if updated != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// CP-09. The Stop path has already replaced the claim, retaining its registered
/// operation. The caller must use the new high-water mark for its terminal batch
/// in this same transaction. Both projections share the terminal revision.
pub(super) fn interrupt_compaction_for_stop(
    tx: &Transaction<'_>,
    target: Target<'_>,
    agent: &AgentState,
    run_id: &str,
    lease: &LeaseToken,
) -> Result<bool, StoreError> {
    SqliteStore::require_lease(tx, target.session_id, target.agent_id, lease)?;
    require_active(agent, run_id)?;
    let previous = agent.version;
    let Some(registration) = read_registration(tx, target, &agent.product_id, previous.journal_seq)? else {
        return Ok(false);
    };
    if registration.run_id != run_id {
        return Err(StoreError::InconsistentState);
    }
    let state = read_compaction_state(tx, target, agent)?;
    let boundary = step_boundary(agent)?;
    // A previous holder can have crashed before finishing. Once the Run has
    // advanced, its abandoned declaration no longer describes the stop point.
    if registration.step != agent.step || registration.journal_seq != previous.journal_seq {
        set_registration(tx, target, lease, None)?;
        return Ok(false);
    }
    validate_start(state, run_id, agent.step, boundary, &registration.operation)?;
    let fact = CompactionFact::prepare(&registration.operation, None)?;
    let fact = associate_input(tx, target, &agent.product_id, run_id, &fact)?;
    let state = apply_outcome(state, &registration.operation, agent.step, fact.outcome)?;
    let version = next_version(tx, &agent.product_id, target, previous, 1)?;
    append_outcome(
        tx,
        target,
        &agent.product_id,
        run_id,
        version,
        database_clock(tx)?,
        &fact,
        None,
    )?;
    write_recovery(tx, target, &agent.product_id, previous, version, state, false, None)?;
    set_registration(tx, target, lease, None)?;
    Ok(true)
}

fn associate_input<'a>(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    fact: &'a CompactionFact,
) -> Result<std::borrow::Cow<'a, CompactionFact>, StoreError> {
    let Some(intent) = fact.intent_through else {
        return Ok(std::borrow::Cow::Borrowed(fact));
    };
    Ok(fact.associate_input(read_projected_input(tx, target, product_id, run_id, intent)?))
}

pub(super) fn record_compaction_input(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: u64,
    content: &str,
    format: i64,
) -> Result<(), StoreError> {
    use serde_json::json;

    let input = CompactionInput::decode(content, &content_digest(content), format)?;
    let content = match input {
        CompactionInput::Explicit { request_id, instruction } => {
            let mut input = json!({"kind": "compact"});
            if let Some(instruction) = instruction {
                input["instruction"] = json!(instruction);
            }
            json!({"request_id": request_id, "input": input})
        }
    }.to_string();
    tx.prepare_cached(
        "INSERT INTO view_compaction_input
            (product_id, session_id, agent_id, seq, run_id, content, content_digest, format_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?.execute(params![product_id, target.session_id, target.agent_id, sql_sequence(seq)?,
        run_id, content, content_digest(&content), format])?;
    Ok(())
}

fn read_projected_input(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: u64,
) -> Result<CompactionInput, StoreError> {
    let (content, digest, format): (String, String, i64) = tx.prepare_cached(
        "SELECT content, content_digest, format_version FROM view_compaction_input
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND seq = ?4 AND run_id = ?5",
    )?.query_row(params![product_id, target.session_id, target.agent_id, sql_sequence(seq)?, run_id], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    }).optional()?.ok_or(StoreError::InconsistentState)?;
    CompactionInput::decode(&content, &digest, format)
}

/// The same transaction-local context projection for an incremental result and
/// for a cold rebuild that replays a verified Journal prefix in sequence order.
pub(super) fn project_compaction_context(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    seq: u64,
    occurred_at: f64,
    content: &Value,
) -> Result<Option<CompactionProjection>, StoreError> {
    context_sql::project(
        tx,
        product_id,
        target.session_id,
        target.agent_id,
        seq,
        occurred_at,
        content,
    )
}

pub(super) fn read_active_context(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
) -> Result<Vec<ActiveContextEntry>, StoreError> {
    context_sql::read_active(tx, product_id, target.session_id, target.agent_id)
}

fn unsigned(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value = row.get::<_, i64>(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn optional_unsigned(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| {
            u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
        })
        .transpose()
}
