//! CP-01–CP-20. MySQL declaration, completion and confirmation of Run maintenance.

use crate::store::compaction::{CompactionArchiveDirectory, CompactionArchiveEntry};
use std::time::Instant;

use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    CompactionOperation, CompactionReceipt, CompactionResult,
    CompactionScope, CompactionState, CompactionStore, LeaseToken, ModelCallOutcome,
    RunVersion, RunWriteGuard, StepIntake, StoreError,
    archive::ArchiveFact,
    compaction::CompactionInput,
    compaction::facts::{
        COMPACTION_KIND, CompactionFact, OwnedScope, Registration, StepBoundary, apply_outcome,
        validate_start,
    },
    journal::{checked_fields, content_digest},
};

use super::{
    database::{MysqlProvider, WriteStage, backend, comparison_now},
    internal_inbox::require_product_unarchived,
    lease::{lock_matching, require_product_current},
    observe::{TimelineFact, project_timeline_fact},
    replay::begin_read_snapshot,
    run::consume_manual_compaction,
    run_facts::{FactWrite, append_fact, journal_source_matches},
    run_state::{
        AgentState, Target, db_time, optional_unsigned, read_compaction_state, read_open_pointers,
        read_product_agent_state, read_product_agent_state_in_snapshot, require_active, sql_sequence,
        unsigned,
    },
};

#[path = "compaction_context.rs"]
mod context;
pub(super) use context::project_compaction_context;


pub(super) async fn project_imported_archives(
    conn: &mut MySqlConnection,
    product_id: &str,
    historical: &[ArchiveFact],
    revision: i64,
) -> Result<(), StoreError> {
    let rev = u64::try_from(revision).map_err(|_| StoreError::InconsistentState)?;
    for fact in historical.iter().filter(|fact| fact.kind == COMPACTION_KIND) {
        checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        // Historical child rows have no live agent view in the fork.
        project_timeline_fact(conn, product_id, TimelineFact {
            session_id: &fact.session_id,
            agent_id: &fact.agent_id,
            seq: u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?,
            rev,
            run_id: fact.run_id.as_deref(),
            step: fact.step.map(u64::try_from).transpose().map_err(|_| StoreError::InconsistentState)?,
            kind: COMPACTION_KIND,
            content: &fact.content,
            occurred_at: fact.occurred_at,
        }, None).await?;
    }
    Ok(())
}

pub(super) async fn compaction_archives(
    connection: &mut MySqlConnection,
    product_id: &str, session_id: &str, agent_id: &str, limit: usize,
) -> Result<CompactionArchiveDirectory, StoreError> {
    let (raw, usage): (Option<String>, i64) = query_as(
        "SELECT compaction_archives, context_archive_seq FROM view_agent
         WHERE product_id = ? AND session_id = ? AND agent_id = ?",
    ).bind(product_id).bind(session_id).bind(agent_id)
        .fetch_one(connection).await.map_err(backend)?;
    CompactionArchiveDirectory::read(raw.as_deref(), usage, limit)
}

impl CompactionStore for MysqlProvider {
    async fn read_compaction_archives(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        _run_id: &str,
        limit: usize,
    ) -> Result<CompactionArchiveDirectory, StoreError> {
        let result = self.bounded(async {
            let mut conn = self.checkout().await?;
            let rows = compaction_archives(&mut conn, product_id, session_id, agent_id, limit).await;
            conn.finish_autocommit_read().await?;
            rows
        }).await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn read_compaction_input(
        &self,
        scope: CompactionScope<'_>,
        intent_through: u64,
    ) -> Result<CompactionInput, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        let result = self
            .bounded(async {
                let mut conn = self.checkout().await?;
                let input = read_input(&mut conn, &scope, intent_through).await;
                conn.finish_autocommit_read().await?;
                input
            })
            .await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn begin_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        guard: RunWriteGuard,
    ) -> Result<(), StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        let wanted = Registration::prepare(&scope, operation)?;
        let target = target_of(&scope);
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.begin_locked(target.session_id).await?;
                let agent = lock_claim(&mut conn, target, &scope).await?;
                guard.check()?;
                validate_registration(&mut conn, target, &agent, &wanted).await?;
                if let Some(previous) =
                    read_registration(&mut conn, target, &agent.product_id, agent.version.journal_seq).await?
                {
                    if previous.run_id != scope.run_id
                        || previous.producer_token == wanted.producer_token
                            && !previous.matches(&wanted)
                    {
                        return Err(StoreError::RequestConflict);
                    }
                }
                set_registration(
                    &mut conn, target, &scope.product_id, &scope.lease, Some(wanted.encode()?),
                ).await?;
                stage.commit(conn, true).await
            })
            .await;
        stage.classify(result)
    }

    async fn confirm_compaction_started(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> Result<bool, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        let wanted = Registration::prepare(&scope, operation)?;
        let target = target_of(&scope);
        let result = self
            .bounded(async {
                let mut conn = begin_read_snapshot(self).await?;
                require_product_unarchived(&mut conn, &scope.product_id, target.session_id).await?;
                require_product_current(
                    &mut conn, &scope.product_id, target.session_id, target.agent_id, &scope.lease,
                ).await?;
                let agent =
                    read_product_agent_state_in_snapshot(&mut conn, target, &scope.product_id).await?;
                require_scope(&agent, &scope)?;
                let confirmed =
                    match read_registration(&mut conn, target, &agent.product_id, agent.version.journal_seq).await? {
                        Some(actual) if actual.matches(&wanted) => true,
                        Some(actual) if actual.producer_token == wanted.producer_token => {
                            return Err(StoreError::RequestConflict);
                        }
                        _ => false,
                    };
                require_product_current(
                    &mut conn, &scope.product_id, target.session_id, target.agent_id, &scope.lease,
                ).await?;
                conn.commit().await?;
                Ok(confirmed)
            })
            .await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn commit_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
        guard: RunWriteGuard,
    ) -> Result<CompactionReceipt, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        let wanted = Registration::prepare(&scope, operation)?;
        let fact = CompactionFact::prepare(operation, Some(result))?;
        let target = target_of(&scope);
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.begin_locked(target.session_id).await?;
                let agent = lock_claim(&mut conn, target, &scope).await?;
                guard.check()?;
                let state = validate_registration(&mut conn, target, &agent, &wanted).await?;
                let actual = read_registration(&mut conn, target, &agent.product_id, agent.version.journal_seq)
                    .await?
                    .ok_or(StoreError::RequestConflict)?;
                if !actual.matches(&wanted) {
                    return Err(StoreError::RequestConflict);
                }
                let previous = agent.version;
                let fact = associate_input(&mut conn, target, &scope.product_id, &scope.run_id, &fact).await?;
                let hooks = fact.hook_rows(&scope)?;
                let version = reserve_version(&mut conn, target, &agent.product_id, previous, hooks.len() + 1).await?;
                let first_seq = version.journal_seq - hooks.len() as u64;
                let state = apply_outcome(state, operation, scope.step, fact.outcome)?;
                let occurred_at = db_time(&mut conn).await?;
                let projection = project_compaction_context(
                    &mut conn,
                    target,
                    &scope.product_id,
                    version.journal_seq,
                    occurred_at,
                    &fact.content,
                )
                .await?;
                let mut tool_state = Vec::with_capacity(hooks.len());
                for (seq, (row, change)) in (first_seq..).zip(hooks) {
                    append_fact(&mut conn, target, &scope.product_id, &scope.run_id, seq, occurred_at, FactWrite {
                        kind: row.kind.name(), step: Some(scope.step), source_key: Some(&row.source_key),
                        content: &row.serialized, digest: &row.digest, call_id: None,
                        batch: None, delivery_digest: None,
                    }).await?;
                    // A `pre_compact` hook state row projects no card.
                    project_timeline_fact(&mut conn, &scope.product_id, TimelineFact {
                        session_id: target.session_id, agent_id: target.agent_id, seq, rev: version.revision,
                        run_id: Some(&scope.run_id), step: Some(scope.step), kind: row.kind.name(),
                        content: &row.serialized, occurred_at,
                    }, None).await?;
                    tool_state.push(change);
                }
                super::tool_state::apply(&mut conn, &scope.product_id, target.session_id, target.agent_id, &tool_state).await?;
                append_outcome(
                    &mut conn,
                    target,
                    &scope.product_id,
                    &scope.run_id,
                    version,
                    occurred_at,
                    &fact,
                    Some(first_seq),
                )
                .await?;
                record_receipt(
                    &mut conn, target, &scope.product_id, previous.journal_seq, version, &fact.receipt_content(),
                ).await?;
                write_recovery(&mut conn, target, &scope.product_id, previous, version, state, true, fact.archive_entry(occurred_at)).await?;
                set_registration(&mut conn, target, &scope.product_id, &scope.lease, None).await?;
                stage.commit(conn, true).await?;
                Ok(CompactionReceipt {
                    previous,
                    version,
                    state,
                    projection,
                    archive: fact.archive_entry(occurred_at),
                    tool_state,
                })
            })
            .await;
        stage.classify(result)
    }

    async fn confirm_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
    ) -> Result<Option<RunVersion>, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        Registration::prepare(&scope, operation)?;
        let fact = CompactionFact::prepare(operation, Some(result))?;
        let result = self
            .bounded(async {
                let mut conn = begin_read_snapshot(self).await?;
                require_product_unarchived(&mut conn, &scope.product_id, &scope.session_id).await?;
                let receipt = confirm_outcome(&mut conn, &scope, &fact).await?;
                conn.commit().await?;
                Ok(receipt)
            })
            .await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn intake_compaction(
        &self,
        scope: CompactionScope<'_>,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        let target = target_of(&scope);
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.checkout().await?;
                if let Some(receipt) = probe_empty_manual_intake(&mut conn, &scope).await? {
                    guard.check()?;
                    conn.finish_autocommit_read().await?;
                    return Ok(receipt);
                }
                let mut conn = self.begin_locked_on(conn, target.session_id).await?;
                let agent = lock_claim(&mut conn, target, &scope).await?;
                if step_boundary(&mut conn, target, &agent).await? != StepBoundary::OpenSettled {
                    return Err(StoreError::RequestConflict);
                }
                if let Some(registration) =
                    read_registration(&mut conn, target, &agent.product_id, agent.version.journal_seq).await?
                    && (registration.run_id != scope.run_id
                        || registration.producer_token == scope.lease.observation_owner())
                {
                    return Err(StoreError::RequestConflict);
                }
                let receipt =
                    consume_manual_compaction(&mut conn, target, &scope.run_id, &agent, &guard)
                        .await?;
                require_product_current(
                    &mut conn, &scope.product_id, target.session_id, target.agent_id, &scope.lease,
                ).await?;
                stage
                    .commit(conn, receipt.previous != receipt.version)
                    .await?;
                Ok(receipt)
            })
            .await;
        stage.classify(result)
    }
}

fn target_of(scope: &OwnedScope) -> Target<'_> {
    Target {
        session_id: &scope.session_id,
        agent_id: &scope.agent_id,
    }
}

async fn lock_claim(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    scope: &OwnedScope,
) -> Result<AgentState, StoreError> {
    require_product_unarchived(conn, &scope.product_id, target.session_id).await?;
    if !lock_matching(conn, target.session_id, target.agent_id, &scope.lease).await? {
        return Err(StoreError::LeaseDenied);
    }
    require_product_current(
        conn, &scope.product_id, target.session_id, target.agent_id, &scope.lease,
    ).await?;
    let agent = read_product_agent_state(conn, target, &scope.product_id).await?;
    require_scope(&agent, scope)?;
    Ok(agent)
}

fn require_scope(agent: &AgentState, scope: &OwnedScope) -> Result<(), StoreError> {
    require_active(agent, &scope.run_id)?;
    if agent.step != scope.step
        || agent.version.journal_seq != scope.expected.journal_seq
        || agent.version.revision < scope.expected.revision
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

async fn read_input(
    conn: &mut MySqlConnection,
    scope: &OwnedScope,
    intent_through: u64,
) -> Result<CompactionInput, StoreError> {
    // The current lease, position, and committed input share one read snapshot.
    type InputRow = (
        bool, bool, Option<String>, Option<String>, Option<i64>, Option<i64>, Option<i64>,
        Option<i64>, Option<String>, Option<String>, Option<i64>,
    );
    let (archived, held, status, run, step, revision, head, intent, content, digest, format): InputRow =
        query_as(concat!(
            "WITH archive AS (
                 SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?) AS archived
             )
             SELECT archive.archived, l.product_id IS NOT NULL,
                    a.status COLLATE utf8mb4_0900_ai_ci, a.run_id COLLATE utf8mb4_0900_ai_ci,
                    a.step, a.rev, a.folded_through, a.compaction_intent_seq, i.content, i.content_digest, i.format_version
             FROM archive LEFT JOIN lease AS l ON l.product_id = ? AND l.session_id = ?
               AND l.agent_id = ? AND l.token = ? AND NOT archive.archived AND l.expires_at > ",
            comparison_now!(),
            " LEFT JOIN view_agent AS a ON a.product_id = l.product_id AND a.session_id = l.session_id
               AND a.agent_id = l.agent_id AND a.creation_state = 'created'
             LEFT JOIN view_compaction_input AS i
                ON i.product_id = a.product_id AND i.session_id = a.session_id
               AND i.agent_id = a.agent_id AND i.seq = a.compaction_intent_seq AND i.run_id = a.run_id",
        ))
        .bind(&scope.product_id)
        .bind(&scope.session_id)
        .bind(&scope.product_id)
        .bind(&scope.session_id)
        .bind(&scope.agent_id)
        .bind(&scope.lease.0)
        .fetch_one(conn)
        .await
        .map_err(backend)?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    if !held {
        return Err(StoreError::LeaseDenied);
    }
    if status.ok_or(StoreError::AgentNotFound)? != "running"
        || run.as_deref() != Some(&scope.run_id)
    {
        return Err(StoreError::RequestConflict);
    }
    let revision = unsigned(revision.ok_or(StoreError::InconsistentState)?)?;
    let head = unsigned(head.ok_or(StoreError::InconsistentState)?)?;
    let step = unsigned(step.ok_or(StoreError::InconsistentState)?)?;
    if step != scope.step
        || head != scope.expected.journal_seq
        || revision < scope.expected.revision
        || intent_through == 0
        || intent_through > head
        || optional_unsigned(intent)? != Some(intent_through)
    {
        return Err(StoreError::RequestConflict);
    }
    let (Some(content), Some(digest), Some(format)) = (content, digest, format) else {
        return Err(StoreError::InconsistentState);
    };
    CompactionInput::decode(&content, &digest, format)
}

async fn validate_registration(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    agent: &AgentState,
    registration: &Registration,
) -> Result<CompactionState, StoreError> {
    let state = read_compaction_state(
        conn,
        target,
        &agent.product_id,
        agent.version,
        agent.step,
        agent.open_model_seq.is_some(),
    )
    .await?;
    let boundary = step_boundary(conn, target, agent).await?;
    validate_start(
        state,
        &registration.run_id,
        agent.step,
        boundary,
        &registration.operation,
    )?;
    Ok(state)
}

async fn step_boundary(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    agent: &AgentState,
) -> Result<StepBoundary, StoreError> {
    Ok(match read_open_pointers(conn, target, agent).await? {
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

async fn read_registration(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    high_water: u64,
) -> Result<Option<Registration>, StoreError> {
    let raw: Option<String> =
        query_scalar("SELECT compaction FROM lease WHERE session_id = ? AND agent_id = ? AND product_id = ?")
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .fetch_optional(conn)
            .await
            .map_err(backend)?
            .ok_or(StoreError::LeaseDenied)?;
    raw.as_deref()
        .map(|raw| Registration::decode(raw, high_water))
        .transpose()
}

async fn set_registration(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    lease: &LeaseToken,
    raw: Option<String>,
) -> Result<(), StoreError> {
    let updated = query(concat!(
        "UPDATE lease SET compaction = ? WHERE product_id = ? AND session_id = ? AND agent_id = ?
         AND token = ? AND expires_at > ",
        comparison_now!(),
    ))
    .bind(raw)
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&lease.0)
    .execute(conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::LeaseDenied);
    }
    Ok(())
}

async fn confirm_outcome(
    conn: &mut MySqlConnection,
    scope: &OwnedScope,
    fact: &CompactionFact,
) -> Result<Option<RunVersion>, StoreError> {
    type Receipt = (
        Option<String>,
        i64,
        Option<i64>,
        Option<i64>,
        Option<Vec<u8>>,
    );
    let found: Option<Receipt> = query_as(concat!(
        "SELECT j.run_id COLLATE utf8mb4_0900_ai_ci, j.seq, r.preceding_seq, r.revision, r.result_digest
         FROM run_source_identity AS j FORCE INDEX (run_source_identity_key)
         LEFT JOIN compaction_receipt AS r ON r.product_id = j.product_id AND r.session_id = j.session_id
           AND r.agent_id = j.agent_id AND r.seq = j.seq
         WHERE j.session_id = ? AND j.agent_id = ? AND j.product_id = ? AND ",
        journal_source_matches!(j, "?"),
    ))
    .bind(&scope.session_id)
    .bind(&scope.agent_id)
    .bind(&scope.product_id)
    .bind(&fact.source_key)
    .bind(&fact.source_key)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    let Some((run, seq, preceding, revision, digest)) = found else {
        return Ok(None);
    };
    let fact = associate_input(conn, target_of(scope), &scope.product_id, &scope.run_id, fact).await?;
    let expected_digest = Sha256::digest(fact.receipt_content().as_bytes());
    let seq = unsigned(seq)?;
    let revision = optional_unsigned(revision)?;
    if run.as_deref() != Some(scope.run_id.as_str())
        || optional_unsigned(preceding)? != Some(scope.expected.journal_seq)
        || revision.is_none_or(|revision| revision <= scope.expected.revision)
        || digest.as_deref() != Some(expected_digest.as_slice())
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(Some(RunVersion {
        revision: revision.ok_or(StoreError::InconsistentState)?,
        journal_seq: seq,
    }))
}

async fn record_receipt(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    preceding_seq: u64,
    version: RunVersion,
    content: &str,
) -> Result<(), StoreError> {
    let digest = Sha256::digest(content.as_bytes());
    query(
        "INSERT INTO compaction_receipt
            (product_id, session_id, agent_id, seq, preceding_seq, revision, result_digest)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(sql_sequence(version.journal_seq)?)
    .bind(sql_sequence(preceding_seq)?)
    .bind(sql_sequence(version.revision)?)
    .bind(digest.as_slice())
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

pub(super) async fn restore_receipts(
    conn: &mut MySqlConnection,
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
        if first != fact.seq || fact.step.is_some() || fact.run_id.is_none() || fact.source_key.is_none() {
            return Err(StoreError::InconsistentState);
        }
        let preceding = index.checked_sub(1).and_then(|index| facts.get(index))
            .ok_or(StoreError::InconsistentState)?;
        checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        record_receipt(
            conn, target, product_id, unsigned(preceding.seq)?,
            RunVersion { journal_seq: unsigned(fact.seq)?, revision: unsigned(revision)? },
            &fact.content,
        ).await?;
    }
    Ok(())
}

async fn associate_input<'a>(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    fact: &'a CompactionFact,
) -> Result<std::borrow::Cow<'a, CompactionFact>, StoreError> {
    let Some(intent) = fact.intent_through else {
        return Ok(std::borrow::Cow::Borrowed(fact));
    };
    let (content, digest, format): (String, String, i64) = query_as(
        "SELECT content, content_digest, format_version FROM view_compaction_input
         WHERE product_id = ? AND session_id = ? AND agent_id = ?
           AND seq = ? AND run_id = ?",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(sql_sequence(intent)?)
    .bind(run_id)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::InconsistentState)?;
    Ok(fact.associate_input(CompactionInput::decode(&content, &digest, format)?))
}

pub(super) async fn record_compaction_input(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: u64,
    content: &str,
    format: i64,
) -> Result<(), StoreError> {
    let input = CompactionInput::decode(content, &content_digest(content), format)?;
    let content = match input {
        CompactionInput::Explicit { request_id, instruction } => {
            let mut input = json!({"kind": "compact"});
            if let Some(instruction) = instruction {
                input["instruction"] = json!(instruction);
            }
            json!({"request_id": request_id, "input": input})
        }
    }
    .to_string();
    query(
        "INSERT INTO view_compaction_input
            (product_id, session_id, agent_id, seq, run_id, content, content_digest, format_version)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(sql_sequence(seq)?)
    .bind(run_id)
    .bind(&content)
    .bind(content_digest(&content))
    .bind(format)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

async fn probe_empty_manual_intake(
    conn: &mut MySqlConnection,
    scope: &OwnedScope,
) -> Result<Option<StepIntake>, StoreError> {
    // MySQL samples UTC_TIMESTAMP at statement start, before any metadata wait.
    // An expiry during the query must fall back to the locked lease check.
    // The step's tool ends may still ride in the Runtime's buffer (C-05):
    // settlement is enforced by the consuming write path (step_boundary), not
    // by this empty probe. CP-13's "settled open step" is the open-step
    // pointers below (`open_model_seq` set and the model completed), which a
    // Run at step 0 never has; the probe carries no step inequality of its own.
    let started = Instant::now();
    let rows: Vec<(i64, i64, i64, Option<i64>, f64)> = query_as(concat!(
        "SELECT a.rev, a.folded_through, a.config_seq, a.context_used, l.expires_at - ",
        comparison_now!(),
        " FROM view_agent AS a JOIN lease AS l USING (product_id, session_id, agent_id)
         WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ? AND a.run_id = ?
           AND a.creation_state = 'created' AND a.status = 'running'
           AND a.step = ? AND a.folded_through = ? AND a.rev >= ?
           AND l.token = ? AND l.compaction IS NULL
           AND a.config_seq BETWEEN 1 AND a.folded_through
           AND a.open_model_seq BETWEEN 1 AND a.folded_through
           AND a.open_model_outcome = 'completed' AND JSON_TYPE(a.open_tools) = 'ARRAY'
           AND NOT EXISTS (SELECT 1 FROM archive_block AS b
                           WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
           AND NOT EXISTS (SELECT 1 FROM inbox AS i WHERE i.product_id = a.product_id AND i.session_id = a.session_id
                           AND i.agent_id = a.agent_id AND i.kind = 'user_message'
                           AND i.compaction_intent = 1)",
    ))
    .bind(&scope.product_id)
    .bind(&scope.session_id)
    .bind(&scope.agent_id)
    .bind(&scope.run_id)
    .bind(sql_sequence(scope.step)?)
    .bind(sql_sequence(scope.expected.journal_seq)?)
    .bind(sql_sequence(scope.expected.revision)?)
    .bind(&scope.lease.0)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    let [(revision, journal_seq, config_seq, context_used, remaining)] = rows.as_slice() else {
        return if rows.is_empty() {
            Ok(None)
        } else {
            Err(StoreError::InconsistentState)
        };
    };
    if !remaining.is_finite() || *remaining <= started.elapsed().as_secs_f64() {
        return Ok(None);
    }
    let version = RunVersion {
        revision: unsigned(*revision)?,
        journal_seq: unsigned(*journal_seq)?,
    };
    Ok(Some(StepIntake {
        parent_revision: None,
        previous: version,
        version,
        messages: Vec::new(),
        message_coordinates: Vec::new(),
        tool_state: Vec::new(),
        intent_through: None,
        context_used: optional_unsigned(*context_used)?,
        config: None,
        config_seq: unsigned(*config_seq)?,
    }))
}

async fn reserve_version(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    previous: RunVersion,
    count: usize,
) -> Result<RunVersion, StoreError> {
    let head = super::commit::read_session_head(conn, product_id, target.session_id).await?;
    let reserved = super::commit::reserve_session_head(
        conn, product_id, target.session_id, head, previous.journal_seq, count,
    ).await?;
    Ok(RunVersion {
        revision: previous
            .revision
            .checked_add(1)
            .ok_or(StoreError::InconsistentState)?,
        journal_seq: reserved + count as u64,
    })
}

async fn append_outcome(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    version: RunVersion,
    occurred_at: f64,
    fact: &CompactionFact,
    first_seq: Option<u64>,
) -> Result<(), StoreError> {
    append_fact(
        conn,
        target,
        product_id,
        run_id,
        version.journal_seq,
        occurred_at,
        FactWrite {
            kind: COMPACTION_KIND,
            step: None,
            source_key: Some(&fact.source_key),
            content: &fact.serialized,
            digest: &fact.digest,
            call_id: None,
            batch: first_seq.map(|seq| (seq, version.revision)),
            delivery_digest: None,
        },
    )
    .await?;
    project_timeline_fact(
        conn,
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
    .await
}

async fn write_recovery(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    previous: RunVersion,
    version: RunVersion,
    state: CompactionState,
    publish_revision: bool,
    archive: Option<CompactionArchiveEntry>,
) -> Result<(), StoreError> {
    let archives = if let Some(entry) = archive {
        let raw: Option<String> = query_scalar(
            "SELECT compaction_archives FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        ).bind(product_id).bind(target.session_id).bind(target.agent_id)
            .fetch_one(&mut *conn).await.map_err(backend)?;
        CompactionArchiveDirectory::extend_stored(raw.as_deref(), version.journal_seq, entry)?
    } else {
        None
    };
    let (overflow, outcome) = state.reactive.columns();
    let published = publish_revision.then_some(sql_sequence(version.revision)?);
    let updated = query(
        "UPDATE view_agent SET compaction_count = ?, compaction_intent_seq = ?,
             reactive_overflow_step = ?, reactive_compaction_outcome = ?, folded_through = ?,
             rev = COALESCE(?, rev), agent_rev = COALESCE(?, agent_rev), context_used = ?,
             compaction_archives = COALESCE(?, compaction_archives)
         WHERE session_id = ? AND agent_id = ? AND product_id = ? AND folded_through = ? AND rev = ?",
    )
    .bind(sql_sequence(state.count)?)
    .bind(state.intent_through.map(sql_sequence).transpose()?)
    .bind(overflow.map(sql_sequence).transpose()?)
    .bind(outcome)
    .bind(sql_sequence(version.journal_seq)?)
    .bind(published)
    .bind(published)
    .bind(state.context_used.map(sql_sequence).transpose()?)
    .bind(archives)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .bind(sql_sequence(previous.journal_seq)?)
    .bind(sql_sequence(previous.revision)?)
    .execute(conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// Write the interrupted outcome under the Stop transaction's replacement lease.
/// Its terminal batch publishes the shared revision and releases the lease.
pub(super) async fn interrupt_compaction_for_stop(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    agent: &AgentState,
    run_id: &str,
    lease: &LeaseToken,
) -> Result<bool, StoreError> {
    require_product_current(conn, &agent.product_id, target.session_id, target.agent_id, lease).await?;
    require_active(agent, run_id)?;
    let previous = agent.version;
    let Some(registration) = read_registration(conn, target, &agent.product_id, previous.journal_seq).await? else {
        return Ok(false);
    };
    if registration.run_id != run_id {
        return Err(StoreError::InconsistentState);
    }
    if registration.step != agent.step || registration.journal_seq != previous.journal_seq {
        set_registration(conn, target, &agent.product_id, lease, None).await?;
        return Ok(false);
    }
    let state = validate_registration(conn, target, agent, &registration).await?;
    let fact = CompactionFact::prepare(&registration.operation, None)?;
    let fact = associate_input(conn, target, &agent.product_id, run_id, &fact).await?;
    let state = apply_outcome(state, &registration.operation, agent.step, fact.outcome)?;
    let version = reserve_version(conn, target, &agent.product_id, previous, 1).await?;
    let clock = db_time(conn).await?;
    append_outcome(conn, target, &agent.product_id, run_id, version, clock, &fact, None).await?;
    write_recovery(conn, target, &agent.product_id, previous, version, state, false, None).await?;
    set_registration(conn, target, &agent.product_id, lease, None).await?;
    Ok(true)
}
