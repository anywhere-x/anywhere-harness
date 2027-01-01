//! CP-01–CP-20. Leased maintenance and its atomic PostgreSQL projection.

use crate::store::compaction::{CompactionArchiveDirectory, CompactionArchiveEntry};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::PgConnection;

use crate::store::{
    ActiveContextEntry, CompactionOperation, CompactionProjection,
    CompactionReceipt, CompactionResult, CompactionScope, CompactionState, CompactionStore,
    ContextCoordinate, LeaseToken, ModelCallOutcome, RunVersion, RunWriteGuard, StepIntake, StoreError,
    archive::ArchiveFact,
    commit::projection::OpenPointers,
    compaction::{
        CompactionInput,
        facts::{
            COMPACTION_KIND, CompactionFact, OwnedScope, Registration, StepBoundary, apply_outcome,
            validate_start,
        },
        projection::{CutEntry, Publication, SUMMARY_ROLE, retained_at},
    },
    journal::{JOURNAL_FORMAT_VERSION, checked_fields, content_digest},
};

use super::{
    PostgresProvider,
    commit::advance_journal_head,
    compaction_state::read_state,
    database::{comparison_now, query_error},
    observe::{TimelineFact, project_timeline_fact},
    run::{
        AgentState, ConfigRead, Target, consume_manual_compaction, lock_agent, optional_unsigned,
        require_valid_lease, signed, unsigned,
    },
};

pub(super) async fn project_imported_archives(
    connection: &mut PgConnection,
    product_id: &str,
    historical: &[ArchiveFact],
    revision: i64,
) -> Result<(), StoreError> {
    let rev = u64::try_from(revision).map_err(|_| StoreError::InconsistentState)?;
    for fact in historical.iter().filter(|fact| fact.kind == COMPACTION_KIND) {
        checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        // Historical child rows have no live agent view in the fork.
        project_timeline_fact(connection, product_id, TimelineFact {
            session_id: &fact.session_id,
            agent_id: &fact.agent_id,
            seq: u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?,
            rev,
            run_id: fact.run_id.as_deref(),
            step: fact.step.map(u64::try_from).transpose().map_err(|_| StoreError::InconsistentState)?,
            kind: COMPACTION_KIND,
            content: &fact.content,
            occurred_at: fact.occurred_at,
        }, false, None).await?;
    }
    Ok(())
}

pub(super) async fn compaction_archives(
    connection: &mut PgConnection,
    product_id: &str, session_id: &str, agent_id: &str, limit: usize,
) -> Result<CompactionArchiveDirectory, StoreError> {
    let (raw, usage): (Option<String>, i64) = query_as(
        "SELECT compaction_archives, context_archive_seq FROM view_agent
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
    ).bind(product_id).bind(session_id).bind(agent_id)
        .fetch_one(connection).await.map_err(query_error)?;
    CompactionArchiveDirectory::read(raw.as_deref(), usage, limit)
}

impl CompactionStore for PostgresProvider {
    async fn read_compaction_archives(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        _run_id: &str,
        limit: usize,
    ) -> Result<CompactionArchiveDirectory, StoreError> {
        let (product, session, agent) = (
            product_id.to_owned(), session_id.to_owned(), agent_id.to_owned(),
        );
        self.read(move |connection| Box::pin(async move {
            compaction_archives(connection, &product, &session, &agent, limit).await
        })).await
    }

    async fn read_compaction_input(
        &self,
        scope: CompactionScope<'_>,
        intent_through: u64,
    ) -> Result<CompactionInput, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        self.read(move |connection| {
            Box::pin(async move { read_input(connection, &scope, intent_through).await })
        })
        .await
    }

    async fn begin_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        guard: RunWriteGuard,
    ) -> Result<(), StoreError> {
        let session = scope.session_id;
        let scope = OwnedScope::try_from(scope)?;
        let wanted = Registration::prepare(&scope, operation)?;
        self.write(Some(session), move |connection| {
            Box::pin(async move {
                let target = target_of(&scope);
                let agent = claim(connection, target, &scope, ConfigRead::Never).await?;
                validate_declaration(connection, target, &agent, &wanted).await?;
                if let Some(previous) =
                    read_registration(connection, target, &agent.product_id, agent.version.journal_seq).await?
                    && (previous.run_id != scope.run_id
                        || (previous.producer_token == wanted.producer_token
                            && !previous.matches(&wanted)))
                {
                    return Err(StoreError::RequestConflict);
                }
                let registration = wanted.encode()?;
                guard.check()?;
                set_registration(connection, target, &scope.lease, Some(&registration)).await
            })
        })
        .await
    }

    async fn confirm_compaction_started(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> Result<bool, StoreError> {
        let scope = OwnedScope::try_from(scope)?;
        let wanted = Registration::prepare(&scope, operation)?;
        self.read(move |connection| {
            Box::pin(async move { confirm_started(connection, &scope, &wanted).await })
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
        let session = scope.session_id;
        let scope = OwnedScope::try_from(scope)?;
        let wanted = Registration::prepare(&scope, operation)?;
        let fact = CompactionFact::prepare(operation, Some(result))?;
        self.write(Some(session), move |connection| {
            Box::pin(async move {
                let target = target_of(&scope);
                let agent = claim(connection, target, &scope, ConfigRead::Never).await?;
                let state = validate_declaration(connection, target, &agent, &wanted).await?;
                let actual = read_registration(connection, target, &agent.product_id, agent.version.journal_seq)
                    .await?
                    .ok_or(StoreError::RequestConflict)?;
                if !actual.matches(&wanted) {
                    return Err(StoreError::RequestConflict);
                }
                let previous = agent.version;
                let fact = associate_input(connection, target, &agent.product_id, &scope.run_id, &fact).await?;
                let hooks = fact.hook_rows(&scope)?;
                let version = next_version(previous, agent.journal_head, hooks.len() + 1)?;
                let first_seq = version.journal_seq - hooks.len() as u64;
                let state = apply_outcome(state, &wanted.operation, scope.step, fact.outcome)?;
                guard.check()?;
                let occurred_at =
                    append_outcome(connection, target, &agent, &scope.run_id, version, &fact, Some(first_seq))
                        .await?;
                let mut tool_state = Vec::with_capacity(hooks.len());
                for (seq, (row, change)) in (first_seq..).zip(hooks) {
                    append_journal_fact(connection, target, &agent.product_id, JournalFact {
                        run_id: &scope.run_id, seq, step: Some(scope.step), kind: row.kind.name(),
                        source_key: &row.source_key, content: &row.serialized, digest: &row.digest,
                        occurred_at: Some(occurred_at), batch: None,
                    }).await?;
                    project_timeline_fact(connection, &agent.product_id, TimelineFact {
                        session_id: target.session_id, agent_id: target.agent_id, seq, rev: version.revision,
                        run_id: Some(&scope.run_id), step: Some(scope.step), kind: row.kind.name(),
                        content: &row.serialized, occurred_at,
                        // A `pre_compact` hook state row projects no card.
                    }, agent.parent_agent_id.is_none(), None).await?;
                    tool_state.push(change);
                }
                super::tool_state::apply(connection, &agent.product_id, target.session_id, target.agent_id, &tool_state).await?;
                record_receipt(
                    connection, target, &agent.product_id, &fact.source_key, previous.journal_seq,
                    version.revision, &fact.receipt_content(),
                ).await?;
                let projection = project_compaction_context(
                    connection,
                    target,
                    &agent.product_id,
                    version.journal_seq,
                    occurred_at,
                    &fact.content,
                )
                .await?;
                write_recovery(connection, target, &agent.product_id, previous, version, state, true, fact.archive_entry(occurred_at)).await?;
                set_registration(connection, target, &scope.lease, None).await?;
                Ok(CompactionReceipt {
                    previous,
                    version,
                    state,
                    projection,
                    archive: fact.archive_entry(occurred_at),
                    tool_state,
                })
            })
        })
        .await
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
        self.read(move |connection| {
            Box::pin(async move { confirm_outcome(connection, &scope, &fact).await })
        })
        .await
    }

    async fn intake_compaction(
        &self,
        scope: CompactionScope<'_>,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let session = scope.session_id;
        let scope = OwnedScope::try_from(scope)?;
        self.write_after_probe(
            session,
            (scope, guard),
            |connection, (scope, guard)| {
                Box::pin(async move {
                    let receipt = probe_empty_manual_intake(connection, scope).await?;
                    if receipt.is_some() {
                        guard.check()?;
                    }
                    Ok(receipt)
                })
            },
            |connection, (scope, guard)| {
                Box::pin(async move {
                    let target = target_of(&scope);
                    let agent = claim(connection, target, &scope, ConfigRead::PendingInput).await?;
                    if step_boundary(&agent)? != StepBoundary::OpenSettled {
                        return Err(StoreError::RequestConflict);
                    }
                    if let Some(registration) =
                        read_registration(connection, target, &agent.product_id, agent.version.journal_seq).await?
                        && (registration.run_id != scope.run_id
                            || registration.producer_token == scope.lease.observation_owner())
                    {
                        return Err(StoreError::RequestConflict);
                    }
                    let receipt = consume_manual_compaction(
                        connection,
                        target,
                        &scope.run_id,
                        &agent,
                        &scope.lease,
                        &guard,
                    )
                    .await?;
                    require_valid_lease(connection, target, &scope.lease).await?;
                    Ok(receipt)
                })
            },
        )
        .await
    }
}


fn target_of(scope: &OwnedScope) -> Target<'_> {
    Target {
        session_id: &scope.session_id,
        agent_id: &scope.agent_id,
    }
}

async fn claim(
    connection: &mut PgConnection,
    target: Target<'_>,
    scope: &OwnedScope,
    config: ConfigRead,
) -> Result<AgentState, StoreError> {
    super::internal_inbox::require_product_unarchived(
        connection, &scope.product_id, target.session_id,
    ).await?;
    let agent = lock_agent(connection, target, &scope.lease, config).await?;
    if agent.product_id != scope.product_id {
        return Err(StoreError::Forbidden);
    }
    agent.require_active(&scope.run_id)?;
    require_position(agent.step, agent.version, scope)?;
    Ok(agent)
}

fn require_position(step: u64, current: RunVersion, scope: &OwnedScope) -> Result<(), StoreError> {
    // Admissions may raise the revision without moving the Journal boundary.
    if step != scope.step
        || current.journal_seq != scope.expected.journal_seq
        || current.revision < scope.expected.revision
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

fn step_boundary(agent: &AgentState) -> Result<StepBoundary, StoreError> {
    Ok(match agent.open_pointers()? {
        None => StepBoundary::Between,
        Some(open) if open_is_settled(&open) => StepBoundary::OpenSettled,
        Some(_) => StepBoundary::OpenUnsettled,
    })
}

fn open_is_settled(open: &OpenPointers) -> bool {
    open.outcome == ModelCallOutcome::Completed
        && open.tools.iter().all(|tool| tool.ended.is_some())
}

async fn validate_declaration(
    connection: &mut PgConnection,
    target: Target<'_>,
    agent: &AgentState,
    wanted: &Registration,
) -> Result<CompactionState, StoreError> {
    let boundary = step_boundary(agent)?;
    let state = read_state(
        connection,
        target,
        &agent.product_id,
        agent.version,
        agent.step,
        agent.open_model_seq.is_some(),
    )
    .await?;
    validate_start(
        state,
        &wanted.run_id,
        agent.step,
        boundary,
        &wanted.operation,
    )?;
    Ok(state)
}

async fn confirm_started(
    connection: &mut PgConnection,
    scope: &OwnedScope,
    wanted: &Registration,
) -> Result<bool, StoreError> {
    // One statement gives archive, lease and agent one MVCC snapshot without
    // taking a session advisory lock or a row lock.
    type Confirmation = (
        bool,
        bool,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    let (archived, held, status, run, step, revision, head, config, registration): Confirmation =
        query_as(concat!(
            "WITH archive AS MATERIALIZED (
                SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1 AND product_id = $4) AS archived
             ), held AS MATERIALIZED (
                SELECT compaction FROM lease WHERE session_id = $1 AND agent_id = $2 AND token = $3 AND product_id = $4
                  AND NOT (SELECT archived FROM archive)
                  AND expires_at > ", comparison_now!(), "
             )
             SELECT archive.archived, EXISTS (SELECT 1 FROM held), a.status, a.run_id, a.step,
                    a.rev, a.folded_through, a.config_seq, (SELECT compaction FROM held)
             FROM archive LEFT JOIN view_agent AS a ON a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $4
               AND a.creation_state = 'created' AND EXISTS (SELECT 1 FROM held)")
        )
        .bind(&scope.session_id)
        .bind(&scope.agent_id)
        .bind(&scope.lease.0)
        .bind(&scope.product_id)
        .fetch_one(connection)
        .await
        .map_err(query_error)?;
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
    let version = RunVersion {
        revision: unsigned(revision.ok_or(StoreError::InconsistentState)?)?,
        journal_seq: unsigned(head.ok_or(StoreError::InconsistentState)?)?,
    };
    let config = unsigned(config.ok_or(StoreError::InconsistentState)?)?;
    if config == 0 || config > version.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    require_position(
        unsigned(step.ok_or(StoreError::InconsistentState)?)?,
        version,
        scope,
    )?;
    let actual = registration
        .as_deref()
        .map(|raw| Registration::decode(raw, version.journal_seq))
        .transpose()?;
    match actual {
        Some(actual) if actual.matches(wanted) => Ok(true),
        Some(actual) if actual.producer_token == wanted.producer_token => {
            Err(StoreError::RequestConflict)
        }
        _ => Ok(false),
    }
}

async fn read_input(
    connection: &mut PgConnection,
    scope: &OwnedScope,
    intent_through: u64,
) -> Result<CompactionInput, StoreError> {
    // The current lease, position, and projected input share one MVCC snapshot.
    type InputRow = (
        bool, bool, Option<String>, Option<String>, Option<i64>, Option<i64>, Option<i64>,
        Option<i64>, Option<String>, Option<String>, Option<i64>,
    );
    let (archived, held, status, run, step, revision, head, intent, content, digest, format): InputRow =
        query_as(concat!(
            "WITH archive AS MATERIALIZED (
                 SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = $1 AND session_id = $2) AS archived
             ), held AS MATERIALIZED (
                 SELECT product_id, session_id, agent_id FROM lease
                 WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND token = $4
                   AND NOT (SELECT archived FROM archive)
                   AND expires_at > ", comparison_now!(), "
             )
             SELECT archive.archived, held.product_id IS NOT NULL, a.status, a.run_id, a.step,
                    a.rev, a.folded_through, a.compaction_intent_seq, i.content, i.content_digest, i.format_version
             FROM archive LEFT JOIN held ON TRUE
             LEFT JOIN view_agent AS a ON a.product_id = held.product_id AND a.session_id = held.session_id
               AND a.agent_id = held.agent_id AND a.creation_state = 'created'
             LEFT JOIN view_compaction_input AS i ON i.product_id = a.product_id AND i.session_id = a.session_id
               AND i.agent_id = a.agent_id AND i.seq = a.compaction_intent_seq AND i.run_id = a.run_id")
        )
        .bind(&scope.product_id)
        .bind(&scope.session_id)
        .bind(&scope.agent_id)
        .bind(&scope.lease.0)
        .fetch_one(connection)
        .await
        .map_err(query_error)?;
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
    let version = RunVersion {
        revision: unsigned(revision.ok_or(StoreError::InconsistentState)?)?,
        journal_seq: unsigned(head.ok_or(StoreError::InconsistentState)?)?,
    };
    require_position(unsigned(step.ok_or(StoreError::InconsistentState)?)?, version, scope)?;
    if intent_through == 0
        || intent_through > version.journal_seq
        || optional_unsigned(intent)? != Some(intent_through)
    {
        return Err(StoreError::RequestConflict);
    }
    let (Some(content), Some(digest), Some(format)) = (content, digest, format) else {
        return Err(StoreError::InconsistentState);
    };
    CompactionInput::decode(&content, &digest, format)
}

async fn confirm_outcome(
    connection: &mut PgConnection,
    scope: &OwnedScope,
    fact: &CompactionFact,
) -> Result<Option<RunVersion>, StoreError> {
    // Archive status and the unique source-key lookup share one snapshot. This
    // checks the old batch even after the Run advances or the lease changes.
    type Confirmation = (
        bool,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<Vec<u8>>,
    );
    let (archived, seq, run, preceding, revision, digest): Confirmation =
        query_as(
            "WITH archive AS MATERIALIZED (
                 SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1 AND product_id = $4) AS archived
             )
             SELECT archive.archived, i.seq, i.run_id, r.preceding_seq, r.revision, r.result_digest
             FROM archive LEFT JOIN run_source_identity AS i ON NOT archive.archived
              AND i.session_id = $1 AND i.agent_id = $2 AND i.source_key = $3 AND i.product_id = $4
             LEFT JOIN compaction_receipt AS r ON r.product_id = i.product_id AND r.session_id = i.session_id
              AND r.agent_id = i.agent_id AND r.source_key = i.source_key",
        )
        .bind(&scope.session_id)
        .bind(&scope.agent_id)
        .bind(&fact.source_key)
        .bind(&scope.product_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(query_error)?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    let Some(seq) = optional_unsigned(seq)? else {
        return Ok(None);
    };
    let fact = associate_input(connection, target_of(scope), &scope.product_id, &scope.run_id, fact).await?;
    let expected_digest = Sha256::digest(fact.receipt_content().as_bytes());
    let revision = optional_unsigned(revision)?;
    if run.as_deref() != Some(&scope.run_id)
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
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    source_key: &str,
    preceding_seq: u64,
    revision: u64,
    content: &str,
) -> Result<(), StoreError> {
    let digest = Sha256::digest(content.as_bytes());
    query(
        "INSERT INTO compaction_receipt
            (product_id, session_id, agent_id, source_key, preceding_seq, revision, result_digest)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(source_key)
    .bind(signed(preceding_seq)?)
    .bind(signed(revision)?)
    .bind(digest.as_slice())
    .execute(connection)
    .await
    .map_err(query_error)?;
    Ok(())
}

pub(super) async fn restore_receipts(
    connection: &mut PgConnection,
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
        let preceding = index.checked_sub(1).and_then(|index| facts.get(index))
            .ok_or(StoreError::InconsistentState)?;
        checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
        record_receipt(
            connection, target, product_id, source_key, unsigned(preceding.seq)?,
            unsigned(revision)?, &fact.content,
        ).await?;
    }
    Ok(())
}

async fn associate_input<'a>(
    connection: &mut PgConnection,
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
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND seq = $4 AND run_id = $5",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(signed(intent)?)
    .bind(run_id)
    .fetch_optional(connection)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::InconsistentState)?;
    Ok(fact.associate_input(CompactionInput::decode(&content, &digest, format)?))
}

pub(super) async fn record_compaction_input(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: i64,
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
    }.to_string();
    query(
        "INSERT INTO view_compaction_input
             (product_id, session_id, agent_id, seq, run_id, content, content_digest, format_version)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq)
    .bind(run_id)
    .bind(&content)
    .bind(content_digest(&content))
    .bind(format)
    .execute(connection)
    .await
    .map_err(query_error)?;
    Ok(())
}

async fn probe_empty_manual_intake(
    connection: &mut PgConnection,
    scope: &OwnedScope,
) -> Result<Option<StepIntake>, StoreError> {
    type Probe = (i64, i64, i64, Option<i64>);
    // The step's tool ends may still ride in the Runtime's buffer (C-05): the
    // empty probe only decides that there is no pending manual message; the
    // consuming write path enforces settlement (step_boundary).
    let row: Option<Probe> = query_as(concat!(
        "SELECT a.rev, a.folded_through, a.config_seq, a.context_used
         FROM view_agent AS a JOIN lease AS l USING (product_id, session_id, agent_id)
         WHERE a.session_id = $1 AND a.agent_id = $2 AND a.run_id = $3 AND a.product_id = $8
           AND a.creation_state = 'created' AND a.status = 'running'
           AND a.step = $4 AND a.folded_through = $5 AND a.rev >= $6
           AND l.token = $7 AND l.expires_at > ", comparison_now!(), "
           AND l.compaction IS NULL AND a.config_seq BETWEEN 1 AND a.folded_through
           AND a.open_model_seq BETWEEN 1 AND a.folded_through
           AND a.open_model_outcome = 'completed' AND a.open_tools IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE product_id = $8 AND session_id = $1)
           AND NOT EXISTS (SELECT 1 FROM inbox WHERE product_id = $8 AND session_id = $1 AND agent_id = $2
                           AND kind = 'user_message' AND compaction_intent)")
    )
    .bind(&scope.session_id)
    .bind(&scope.agent_id)
    .bind(&scope.run_id)
    .bind(signed(scope.step)?)
    .bind(signed(scope.expected.journal_seq)?)
    .bind(signed(scope.expected.revision)?)
    .bind(&scope.lease.0)
    .bind(&scope.product_id)
    .fetch_optional(connection)
    .await
    .map_err(query_error)?;
    let Some((rev, head, config_seq, context_used)) = row else {
        return Ok(None);
    };
    let version = RunVersion {
        revision: unsigned(rev)?,
        journal_seq: unsigned(head)?,
    };
    Ok(Some(StepIntake {
        parent_revision: None,
        previous: version,
        version,
        messages: Vec::new(),
        message_coordinates: Vec::new(),
        tool_state: Vec::new(),
        config: None,
        config_seq: unsigned(config_seq)?,
        intent_through: None,
        context_used: optional_unsigned(context_used)?,
    }))
}

async fn read_registration(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    high_water: u64,
) -> Result<Option<Registration>, StoreError> {
    let raw: Option<String> =
        query_scalar("SELECT compaction FROM lease WHERE session_id = $1 AND agent_id = $2 AND product_id = $3")
            .bind(target.session_id)
            .bind(target.agent_id)
            .bind(product_id)
            .fetch_one(connection)
            .await
            .map_err(query_error)?;
    raw.as_deref()
        .map(|value| Registration::decode(value, high_water))
        .transpose()
}

async fn set_registration(
    connection: &mut PgConnection,
    target: Target<'_>,
    lease: &LeaseToken,
    raw: Option<&str>,
) -> Result<(), StoreError> {
    let updated = query(concat!(
        "UPDATE lease SET compaction = $4 WHERE session_id = $1 AND agent_id = $2 AND token = $3
           AND expires_at > ", comparison_now!()
        )
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&lease.0)
    .bind(raw)
    .execute(connection)
    .await
    .map_err(query_error)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::LeaseDenied);
    }
    Ok(())
}

/// The version after one more fact. The fact is numbered from the session's
/// allocation position, which is never below this subject's own upper bound
/// (S-05 shared session sequence): another subject may have moved the session
/// head past `previous.journal_seq`, and a fact numbered from the stale
/// subject bound would collide with that subject's next batch.
fn next_version(previous: RunVersion, journal_head: u64, count: usize) -> Result<RunVersion, StoreError> {
    if journal_head < previous.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    Ok(RunVersion {
        revision: previous
            .revision
            .checked_add(1)
            .ok_or(StoreError::InconsistentState)?,
        journal_seq: journal_head
            .checked_add(count as u64)
            .ok_or(StoreError::InconsistentState)?,
    })
}

struct JournalFact<'a> {
    run_id: &'a str,
    seq: u64,
    step: Option<u64>,
    kind: &'a str,
    source_key: &'a str,
    content: &'a str,
    digest: &'a str,
    occurred_at: Option<f64>,
    batch: Option<(u64, u64)>,
}

async fn append_journal_fact(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    fact: JournalFact<'_>,
) -> Result<f64, StoreError> {
    query_scalar(
        "INSERT INTO journal (session_id, agent_id, seq, type, run_id, source_key, occurred_at,
                              format_version, content, content_digest, commit_first_seq, commit_revision, product_id, step)
         VALUES ($1, $2, $3, $4, $5, $6,
                 COALESCE($7, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision),
                 $8, $9, $10, $11, $12, $13, $14)
         ON CONFLICT (product_id, session_id, agent_id, source_key) WHERE source_key IS NOT NULL AND NOT imported DO NOTHING
         RETURNING occurred_at",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(signed(fact.seq)?)
    .bind(fact.kind)
    .bind(fact.run_id)
    .bind(fact.source_key)
    .bind(fact.occurred_at)
    .bind(JOURNAL_FORMAT_VERSION)
    .bind(fact.content)
    .bind(fact.digest)
    .bind(fact.batch.map(|(seq, _)| signed(seq)).transpose()?)
    .bind(fact.batch.map(|(_, revision)| signed(revision)).transpose()?)
    .bind(product_id)
    .bind(fact.step.map(signed).transpose()?)
    .fetch_optional(connection)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::RequestConflict)
}

async fn append_outcome(
    connection: &mut PgConnection,
    target: Target<'_>,
    agent: &AgentState,
    run_id: &str,
    version: RunVersion,
    fact: &CompactionFact,
    first_seq: Option<u64>,
) -> Result<f64, StoreError> {
    let occurred_at = append_journal_fact(connection, target, &agent.product_id, JournalFact {
        run_id, seq: version.journal_seq, step: None, kind: COMPACTION_KIND,
        source_key: &fact.source_key, content: &fact.serialized, digest: &fact.digest,
        occurred_at: None, batch: first_seq.map(|seq| (seq, version.revision)),
    }).await?;
    // The fact took `version.journal_seq` of the session; move the session
    // allocation position in this same transaction. Compare-and-set on the
    // position the caller read: the row is locked for this transaction.
    advance_journal_head(
        connection,
        &agent.product_id,
        target.session_id,
        agent.journal_head,
        version.journal_seq,
    )
    .await?;
    project_timeline_fact(
        connection,
        &agent.product_id,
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
        agent.parent_agent_id.is_none(),
        None,
    )
    .await?;
    Ok(occurred_at)
}

async fn write_recovery(
    connection: &mut PgConnection,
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
            "SELECT compaction_archives FROM view_agent WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
        ).bind(product_id).bind(target.session_id).bind(target.agent_id)
            .fetch_one(&mut *connection).await.map_err(query_error)?;
        CompactionArchiveDirectory::extend_stored(raw.as_deref(), version.journal_seq, entry)?
    } else {
        None
    };
    let (overflow_step, reactive) = state.reactive.columns();
    let updated = query(
        "UPDATE view_agent SET compaction_count = $3, compaction_intent_seq = $4,
                reactive_overflow_step = $5, reactive_compaction_outcome = $6, folded_through = $7,
                rev = CASE WHEN $8 THEN $9 ELSE rev END,
                agent_rev = CASE WHEN $8 THEN $9 ELSE agent_rev END, context_used = $12,
                compaction_archives = COALESCE($14, compaction_archives)
         WHERE session_id = $1 AND agent_id = $2 AND folded_through = $10 AND rev = $11 AND product_id = $13",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(signed(state.count)?)
    .bind(state.intent_through.map(signed).transpose()?)
    .bind(overflow_step.map(signed).transpose()?)
    .bind(reactive)
    .bind(signed(version.journal_seq)?)
    .bind(publish_revision)
    .bind(signed(version.revision)?)
    .bind(signed(previous.journal_seq)?)
    .bind(signed(previous.revision)?)
    .bind(state.context_used.map(signed).transpose()?)
    .bind(product_id)
    .bind(archives)
    .execute(connection)
    .await
    .map_err(query_error)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// The Stop path already owns the replacement lease, which retains the old
/// declaration. It publishes the terminal revision with its following batch.
pub(super) async fn interrupt_compaction_for_stop(
    connection: &mut PgConnection,
    target: Target<'_>,
    agent: &AgentState,
    run_id: &str,
    lease: &LeaseToken,
) -> Result<bool, StoreError> {
    require_valid_lease(connection, target, lease).await?;
    agent.require_active(run_id)?;
    let previous = agent.version;
    let Some(registration) = read_registration(connection, target, &agent.product_id, previous.journal_seq).await?
    else {
        return Ok(false);
    };
    if registration.run_id != run_id {
        return Err(StoreError::InconsistentState);
    }
    if registration.step != agent.step || registration.journal_seq != previous.journal_seq {
        set_registration(connection, target, lease, None).await?;
        return Ok(false);
    }
    let state = validate_declaration(connection, target, agent, &registration).await?;
    let fact = CompactionFact::prepare(&registration.operation, None)?;
    let fact = associate_input(connection, target, &agent.product_id, run_id, &fact).await?;
    let state = apply_outcome(state, &registration.operation, agent.step, fact.outcome)?;
    let version = next_version(previous, agent.journal_head, 1)?;
    append_outcome(connection, target, agent, run_id, version, &fact, None).await?;
    write_recovery(connection, target, &agent.product_id, previous, version, state, false, None).await?;
    set_registration(connection, target, lease, None).await?;
    Ok(true)
}

/// Apply a verified outcome inside the caller's transaction using real Journal
/// coordinates. The producer can keep its already loaded retained messages.
pub(super) async fn project_compaction_context(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    seq: u64,
    occurred_at: f64,
    content: &Value,
) -> Result<Option<CompactionProjection>, StoreError> {
    let Some(publication) = Publication::from_fact(content)? else {
        return Ok(None);
    };
    let entries = read_cut_layout(connection, target, product_id).await?;
    if entries.iter().any(|entry| entry.coordinate.seq >= seq) {
        return Err(StoreError::InconsistentState);
    }
    let retained = retained_at(&entries, publication.cut)?;
    let projection = publication.project(seq, occurred_at, retained)?;
    let folded_count = entries.len() - projection.retained.len();
    let folded = &entries[..folded_count];
    let seq = signed(seq)?;
    let (folded, inserted): (i64, i64) = query_as(
        "WITH folded AS (
            UPDATE view_context AS c SET state = 'folded', message = NULL, last_seq = $3
            FROM unnest($4::bigint[], $5::bigint[]) AS x(seq, idx)
            WHERE c.session_id = $1 AND c.agent_id = $2 AND c.state = 'active' AND c.product_id = $12
              AND (c.seq, c.idx) = (x.seq, x.idx) RETURNING 1
         ), published AS (
            INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, message, product_id)
            VALUES ($1, $2, $3, $6, $7, $3, $8, $12), ($1, $2, $3, $9, $10, $3, $11, $12)
            RETURNING 1
         ) SELECT (SELECT count(*) FROM folded), (SELECT count(*) FROM published)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq)
    .bind(
        folded
            .iter()
            .map(|entry| signed(entry.coordinate.seq))
            .collect::<Result<Vec<_>, _>>()?,
    )
    .bind(
        folded
            .iter()
            .map(|entry| signed(entry.coordinate.idx))
            .collect::<Result<Vec<_>, _>>()?,
    )
    .bind(signed(projection.summary.coordinate.idx)?)
    .bind(format!("summary:{seq}"))
    .bind(projection.summary.message.to_string())
    .bind(signed(projection.reminder.coordinate.idx)?)
    .bind(format!("notice:{seq}"))
    .bind(projection.reminder.message.to_string())
    .bind(product_id)
    .fetch_one(connection)
    .await
    .map_err(query_error)?;
    if usize::try_from(folded).ok() != Some(folded_count) || inserted != 2 {
        return Err(StoreError::InconsistentState);
    }
    Ok(Some(projection))
}

async fn read_cut_layout(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Vec<CutEntry>, StoreError> {
    // Return coordinates and dependency IDs. PostgreSQL's JSON extraction
    // rejects escaped U+0000, so decode those exceptional rows in Rust. Use
    // json rather than jsonb to preserve the range of valid JSON numbers.
    type LayoutRow = (
        i64,
        i64,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let rows: Vec<LayoutRow> = query_as(
        "SELECT c.seq, c.idx,
                CASE WHEN json_typeof(shape.role) = 'string' THEN shape.role #>> '{}' END,
                CASE WHEN shape.role #>> '{}' = 'assistant' AND json_typeof(shape.tool_calls) = 'array'
                  THEN (SELECT COALESCE(json_agg(call -> 'id' ORDER BY ord), '[]'::json)::text
                        FROM json_array_elements(shape.tool_calls) WITH ORDINALITY AS item(call, ord))
                END,
                CASE WHEN shape.role #>> '{}' = 'tool' AND json_typeof(shape.tool_call_id) = 'string'
                  THEN shape.tool_call_id #>> '{}' END,
                CASE WHEN source.body IS NULL THEN c.message END
         FROM view_context AS c
         CROSS JOIN LATERAL (SELECT CASE WHEN strpos(c.message, chr(92) || 'u0000') = 0
                                         THEN c.message::json END AS body) AS source
         LEFT JOIN LATERAL json_to_record(source.body) AS shape(role json, tool_calls json, tool_call_id json) ON true
         WHERE c.session_id = $1 AND c.agent_id = $2 AND c.state = 'active' AND c.product_id = $3 ORDER BY c.seq, c.idx",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_all(connection)
    .await
    .map_err(query_error)?;
    let mut entries = Vec::with_capacity(rows.len());
    for (seq, idx, role, calls, result_of, raw) in rows {
        let coordinate = ContextCoordinate {
            seq: unsigned(seq)?,
            idx: unsigned(idx)?,
        };
        if let Some(raw) = raw {
            let message = serde_json::from_str(&raw).map_err(|_| StoreError::InconsistentState)?;
            entries.push(CutEntry::from_active(&ActiveContextEntry {
                coordinate,
                message,
            })?);
            continue;
        }
        let role = role.ok_or(StoreError::InconsistentState)?;
        let calls = if role == "assistant" {
            let calls = calls.as_deref().ok_or(StoreError::InconsistentState)?;
            serde_json::from_str(calls).map_err(|_| StoreError::InconsistentState)?
        } else {
            Vec::new()
        };
        if role == "tool" && result_of.is_none() {
            return Err(StoreError::InconsistentState);
        }
        entries.push(CutEntry {
            coordinate,
            summary: role == SUMMARY_ROLE,
            calls,
            result_of,
        });
    }
    // The SQL order supplies the original order within each partition.
    entries.sort_by_key(|entry| !entry.summary);
    Ok(entries)
}
