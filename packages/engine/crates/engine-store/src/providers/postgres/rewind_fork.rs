//! Rewind and fork serialize with other PostgreSQL writes to the same sessions.

use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgConnection, PgRow};

use crate::store::{
    StoreError,
    admission::VerifiedProduct,
    archive::{ArchiveFact, ArchivePayload, restore::ArchiveProjection},
    journal::checked_fields,
    rewind_fork::{
        ForkOrigin, ForkOutcome, RewindCommit,
        RewindForkError, RewindForkStore, RewindRejection, RewindRequest, SessionFork,
        SessionForkRequest, SessionRewind, TimelineReset,
        inherited_subagents, rewind_target, session_fork_source_key,
    },
};

use super::{
    PostgresProvider,
    admission::{product_query, with_product},
    database::{comparison_now, query_error},
    observe::{TimelineFact, project_timeline_fact},
    run::{Target, optional_unsigned, unsigned},
};

// Domain refusals happen before the first write. Errors during journal writes
// or projection publication reach the transaction as rollback failures.
type Outcome<T> = Result<Result<T, RewindForkError>, StoreError>;

impl RewindForkStore for PostgresProvider {
    async fn rewind_session(&self, input: SessionRewind<'_>) -> Result<RewindCommit, RewindForkError> {
        let request = RewindRequest::from_checkpoint(input)?;
        let masks = self.masks.clone();
        self.write(Some(input.session_id), move |connection| {
            let masks = masks.clone();
            Box::pin(async move { rewind(connection, request, &masks).await })
        })
        .await?
    }

    async fn fork_session(&self, input: SessionFork<'_>) -> Result<ForkOutcome, RewindForkError> {
        use sha2::{Digest, Sha256};

        let request = SessionForkRequest::try_from(input)?;
        let identity = serde_json::to_vec(&[input.product.product_id, input.request_id])
            .map_err(|_| StoreError::InvalidIdentity)?;
        let fence = format!("session-fork-request:{:x}", Sha256::digest(identity));
        let masks = self.masks.clone();
        self.write_sessions(&[input.source_session_id, &fence], move |connection| {
            let masks = masks.clone();
            Box::pin(async move { fork_current(connection, request, &masks).await })
        }).await?
    }
}


async fn fork_current(
    connection: &mut PgConnection,
    request: SessionForkRequest,
    masks: &crate::store::step_mask::MaskState,
) -> Outcome<ForkOutcome> {
    verify_product(connection, &request.product).await?;
    let product = &request.product.id;
    // Read both locations from one snapshot. A concurrent archive or restore
    // moves the witness atomically between the journal and the archive block.
    let existing = query(&format!(
        r#"SELECT {FACT_COLUMNS}, NULL::bytea AS packed FROM journal
         WHERE product_id = $1 AND fork_request_id IS NOT NULL
           AND sha256(replace(fork_request_id, E'\\', E'\\\\')::bytea)
                = sha256(replace($2, E'\\', E'\\\\')::bytea)
         UNION ALL
         SELECT session_id, agent_id, NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, payload
         FROM archive_block WHERE product_id = $1 AND payload IS NOT NULL
           AND fork_request_id IS NOT NULL
           AND sha256(replace(fork_request_id, E'\\', E'\\\\')::bytea)
                = sha256(replace($2, E'\\', E'\\\\')::bytea)"#,
    )).bind(product).bind(&request.request_id)
        .fetch_optional(&mut *connection).await.map_err(query_error)?;
    if let Some(row) = existing {
        let packed: Option<Vec<u8>> = row.try_get("packed").map_err(query_error)?;
        let outcome = match packed {
            Some(packed) => {
                let payload = ArchivePayload::decode(&packed)?;
                let fact = payload.rows.iter().find(|fact| fact.kind == "session.forked" && !fact.imported)
                    .ok_or(StoreError::InconsistentState)?;
                request.replay(fact)?
            }
            None => request.replay(&decode_fact(row).map_err(query_error)?)?,
        };
        return Ok(Ok(outcome));
    }

    let session = &request.source_session_id;
    match super::internal_inbox::require_product_unarchived(connection, product, session).await {
        Ok(()) => {}
        Err(StoreError::SessionArchived) => return Ok(Err(RewindForkError::SessionNotFound)),
        Err(error) => return Err(error),
    }
    let Some(agent) = main_agent(connection, session, product).await? else {
        return Ok(Err(RewindForkError::SessionNotFound));
    };
    let source = Target { session_id: session, agent_id: &agent };
    if !terminal_at(connection, source, product, request.through).await?
        || inside_dead_zone(connection, source, product, request.through).await?
    {
        return Ok(Err(RewindForkError::NotABoundary));
    }
    let seq = request.through.checked_add(1).ok_or(StoreError::InconsistentState)?;
    let destination = super::admission::fresh_unmarked_session_id(connection).await?;
    let target = Target { session_id: &destination, agent_id: &agent };
    let now = database_time(connection).await?;
    let mut main = verified_prefix(connection, source, product, request.through).await?;
    let origin = fact_by_source(connection, source, product, &session_fork_source_key(session)).await?;
    let origin = origin.as_ref().map(ForkOrigin::read).transpose()?;
    let inherited = match inherited_subagents(session, &main, origin.as_ref()) {
        Ok(inherited) => inherited,
        Err(RewindForkError::Store(error)) => return Err(error),
        Err(error) => return Ok(Err(error)),
    };
    for fact in &mut main {
        fact.session_id.clone_from(&destination);
        fact.imported = true;
    }
    let marker = request.marker(&destination, &agent, seq, now, inherited);
    main.push(marker);
    let factory = masks.factory();
    let projection = ArchiveProjection::fold_with_masks(product, &main, factory.as_ref())?;
    // A fork creates a session under a new id: nothing was cached for it.
    masks.forget_session(&destination);
    let copied: i64 = query_scalar(
        "WITH recorded AS (
         INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
                              format_version, content, content_digest, call_id, commit_first_seq,
                              commit_revision, delivery_digest, imported, product_id)
         SELECT $1, agent_id, seq, type, run_id, step, source_key, occurred_at, format_version, content,
                content_digest, call_id, commit_first_seq, commit_revision, delivery_digest, TRUE, product_id
         FROM journal WHERE product_id = $2 AND session_id = $3 AND seq BETWEEN 1 AND $4
         RETURNING type, run_id
         ), registered AS (
         INSERT INTO run_identity (product_id, session_id, run_id)
         SELECT $2, $1, run_id FROM recorded WHERE type = 'run.started'
         ) SELECT count(*) FROM recorded",
    ).bind(&destination).bind(product).bind(session).bind(request.through)
        .fetch_one(&mut *connection).await.map_err(query_error)?;
    let count = unsigned(request.through)?;
    if unsigned(copied)? != count {
        return Err(StoreError::InconsistentState);
    }
    append_marker(connection, product, main.last().ok_or(StoreError::InconsistentState)?, Some(&request.request_id)).await?;
    install_projection(connection, target, product, projection, seq, 1, true).await?;
    let historical = query(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE product_id = $1 AND session_id = $2
         AND agent_id <> $3 AND type = 'context.compaction' ORDER BY seq",
    )).bind(product).bind(&destination).bind(&agent)
        .try_map(decode_fact).fetch_all(&mut *connection).await.map_err(query_error)?;
    super::compaction::project_imported_archives(connection, product, &historical, 1).await?;
    Ok(Ok(ForkOutcome::Forked {
        session_id: destination,
        agent_id: agent,
        copied_rows: count,
        up_to_seq: count,
    }))
}

async fn rewind(
    connection: &mut PgConnection,
    mut request: RewindRequest,
    masks: &crate::store::step_mask::MaskState,
) -> Outcome<RewindCommit> {
    verify_product(connection, &request.product).await?;
    super::internal_inbox::require_product_unarchived(
        connection, &request.product.id, &request.session_id,
    ).await?;
    let Some(agent_id) = main_agent(connection, &request.session_id, &request.product.id).await? else {
        return Ok(Err(RewindForkError::SessionNotFound));
    };
    request.agent_id = agent_id;
    let target = Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    };
    let Some(agent) = agent_at(connection, target, &request.product.id).await? else {
        return Err(StoreError::AgentNotFound);
    };
    verify_creation(connection, target, &agent).await?;
    if agent.parent.is_some() {
        return Ok(Err(rejected(RewindRejection::Subagent)));
    }
    // The original marker remains authoritative even when a later rewind hid
    // it, and the original result is available while a newer Run is active.
    if let Some(original) = fact_by_source(connection, target, &request.product.id, &request.source_key).await? {
        return Ok(Err(RewindForkError::RewindRejected {
            reason: RewindRejection::Duplicate,
            receipt: request.replayed_receipt(&original)?,
        }));
    }
    if agent.status != "idle" || active_lease(connection, target, &request.product.id).await? {
        return Ok(Err(RewindForkError::AgentBusy));
    }
    if has_pending_work(connection, target, &request.product.id).await? {
        return Ok(Err(RewindForkError::AgentBusy));
    }
    let Ok(to_seq) = i64::try_from(request.to_seq) else {
        return Ok(Err(rejected(RewindRejection::NotABoundary)));
    };
    if to_seq != 0 && !terminal_at(connection, target, &request.product.id, to_seq).await? {
        return Ok(Err(rejected(RewindRejection::NotABoundary)));
    }
    if inside_dead_zone(connection, target, &request.product.id, to_seq).await? {
        return Ok(Err(rejected(RewindRejection::DeadZone)));
    }
    let head: i64 = query_scalar(
        "SELECT COALESCE(max(seq), 0) FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&request.product.id)
    .fetch_one(&mut *connection)
    .await
    .map_err(query_error)?;
    if head != agent.head || head < 1 {
        return Err(StoreError::InconsistentState);
    }
    // The marker is numbered from the session allocation position, which is
    // never below this main agent's own head (S-05): another subject may hold
    // positions above `head`, and numbering from the stale subject bound
    // would collide with that subject's next batch.
    if agent.journal_head < head {
        return Err(StoreError::InconsistentState);
    }
    let sequence = agent
        .journal_head
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    let revision = agent
        .rev
        .checked_add(1)
        .filter(|rev| *rev > 0)
        .ok_or(StoreError::InconsistentState)?;
    let mut rows = verified_prefix(connection, target, &request.product.id, head).await?;
    let now = database_time(connection).await?;
    rows.push(request.marker(sequence, now));
    let factory = masks.factory();
    let projection = ArchiveProjection::fold_with_masks(&request.product.id, &rows, factory.as_ref())?;
    // A rewind hides part of the history and rebuilds the rest: the rebuilt
    // sequences can name other configurations than before.
    masks.forget_session(&request.session_id);
    append_marker(
        connection,
        &request.product.id,
        rows.last().ok_or(StoreError::InconsistentState)?,
        None,
    )
    .await?;
    install_projection(
        connection,
        target,
        &request.product.id,
        projection,
        sequence,
        revision,
        false,
    )
    .await?;
    Ok(Ok(RewindCommit {
        receipt: request.receipt(sequence)?,
        timeline_reset: TimelineReset { revision },
    }))
}

fn rejected(reason: RewindRejection) -> RewindForkError {
    RewindForkError::RewindRejected {
        reason,
        receipt: None,
    }
}

async fn has_pending_work(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<bool, StoreError> {
    query_scalar(
        "SELECT blocks IS NOT NULL OR EXISTS (
             SELECT 1 FROM inbox WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
         ) FROM view_agent WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .fetch_one(connection)
    .await
    .map_err(query_error)
}

async fn verify_product(
    connection: &mut PgConnection,
    product: &VerifiedProduct,
) -> Result<(), StoreError> {
    let (current,): (bool,) = product_query(with_product!(" SELECT allowed FROM auth"), product)
        .fetch_one(connection)
        .await
        .map_err(query_error)?;
    if current {
        Ok(())
    } else {
        Err(StoreError::UnverifiedProduct)
    }
}

struct Agent {
    owner: String,
    parent: Option<String>,
    status: String,
    head: i64,
    rev: i64,
    /// The session allocation position on the main row (S-05). Rewind and
    /// fork act on the main agent, so this is the subject's own column value.
    journal_head: i64,
}

async fn agent_at(
    connection: &mut PgConnection,
    target: Target<'_>,
    owner: &str,
) -> Result<Option<Agent>, StoreError> {
    query(
        "SELECT product_id, parent_agent_id, status, folded_through, rev, journal_head FROM view_agent
         WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND creation_state = 'created'",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .try_map(|row: PgRow| {
        Ok(Agent {
            owner: row.try_get(0)?,
            parent: row.try_get(1)?,
            status: row.try_get(2)?,
            head: row.try_get(3)?,
            rev: row.try_get(4)?,
            journal_head: row.try_get(5)?,
        })
    })
    .fetch_optional(connection)
    .await
    .map_err(query_error)
}

async fn main_agent(
    connection: &mut PgConnection,
    session: &str,
    product_id: &str,
) -> Result<Option<String>, StoreError> {
    query_scalar(
        "SELECT agent_id FROM view_agent WHERE session_id = $1 AND product_id = $2 AND parent_agent_id IS NULL AND creation_state = 'created'",
    )
    .bind(session).bind(product_id).fetch_optional(connection).await.map_err(query_error)
}

async fn verify_creation(
    connection: &mut PgConnection,
    target: Target<'_>,
    agent: &Agent,
) -> Result<(), StoreError> {
    let first: i64 = query_scalar(
        "SELECT seq FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 ORDER BY seq LIMIT 1",
    )
    .bind(target.session_id).bind(target.agent_id).bind(&agent.owner)
    .fetch_optional(&mut *connection).await.map_err(query_error)?
    .ok_or(StoreError::InconsistentState)?;
    let fact = fact_at(connection, target, &agent.owner, first)
        .await?
        .filter(|fact| fact.kind == "session.created" && (first == 1 || agent.parent.is_some()))
        .ok_or(StoreError::InconsistentState)?;
    let fields = checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
    let field = |name| {
        fields.get(name).map_or(Ok(None), |raw| {
            serde_json::from_str::<Option<String>>(raw.get())
                .map_err(|_| StoreError::InconsistentState)
        })
    };
    let fact_owner = field("product_id")?;
    let correct_owner = match (&fact_owner, &agent.parent) {
        (Some(owner), _) => owner == &agent.owner,
        (None, Some(_)) => true,
        (None, None) => false,
    };
    if !correct_owner || field("parent_agent_id")? != agent.parent {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn active_lease(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<bool, StoreError> {
    query_scalar(concat!(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = $1 AND agent_id = $2 AND product_id = $3
            AND expires_at > ", comparison_now!(), ")",
    ))
    .bind(target.session_id)
    .bind(target.agent_id).bind(product_id)
    .fetch_one(connection)
    .await
    .map_err(query_error)
}

async fn database_time(connection: &mut PgConnection) -> Result<f64, StoreError> {
    let now: f64 =
        query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision")
            .fetch_one(connection)
            .await
            .map_err(query_error)?;
    if now.is_finite() && now >= 0.0 {
        Ok(now)
    } else {
        Err(StoreError::InconsistentState)
    }
}

pub(super) const FACT_COLUMNS: &str = "session_id, agent_id, seq, type, run_id, step, source_key,
    occurred_at, format_version, content, content_digest, call_id, commit_first_seq, commit_revision,
    delivery_digest, imported";

pub(super) fn decode_fact(row: PgRow) -> Result<ArchiveFact, sqlx_core::error::Error> {
    Ok(ArchiveFact {
        session_id: row.try_get(0)?,
        agent_id: row.try_get(1)?,
        seq: row.try_get(2)?,
        kind: row.try_get(3)?,
        run_id: row.try_get(4)?,
        step: row.try_get(5)?,
        source_key: row.try_get(6)?,
        occurred_at: row.try_get(7)?,
        format_version: row.try_get(8)?,
        content: row.try_get(9)?,
        content_digest: row.try_get(10)?,
        call_id: row.try_get(11)?,
        commit_first_seq: row.try_get(12)?,
        commit_revision: row.try_get(13)?,
        delivery_digest: row.try_get(14)?,
        imported: row.try_get(15)?,
    })
}

async fn fact_at(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    seq: i64,
) -> Result<Option<ArchiveFact>, StoreError> {
    query(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $4 AND seq = $3"
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq).bind(product_id)
    .try_map(decode_fact)
    .fetch_optional(connection)
    .await
    .map_err(query_error)
}

async fn fact_by_source(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    key: &str,
) -> Result<Option<ArchiveFact>, StoreError> {
    query(&format!("SELECT {FACT_COLUMNS} FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $4 AND source_key = $3 AND NOT imported"))
        .bind(target.session_id).bind(target.agent_id).bind(key).bind(product_id).try_map(decode_fact)
        .fetch_optional(connection).await.map_err(query_error)
}

async fn terminal_at(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    seq: i64,
) -> Result<bool, StoreError> {
    let Some(fact) = fact_at(connection, target, product_id, seq).await? else {
        return Ok(false);
    };
    checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
    Ok(fact.kind == "run.ended")
}

async fn inside_dead_zone(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    seq: i64,
) -> Result<bool, StoreError> {
    let rows = query(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $4
         AND type = 'session.rewound' AND seq > $3 ORDER BY seq",
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(seq).bind(product_id)
    .try_map(decode_fact)
    .fetch_all(connection)
    .await
    .map_err(query_error)?;
    let mut covered = false;
    for row in &rows {
        covered |= rewind_target(row)? < seq;
    }
    Ok(covered)
}

async fn verified_prefix(
    connection: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
    through: i64,
) -> Result<Vec<ArchiveFact>, StoreError> {
    let rows = query(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $4 AND seq <= $3 ORDER BY seq",
    ))
    .bind(target.session_id).bind(target.agent_id).bind(through).bind(product_id).try_map(decode_fact)
    .fetch_all(connection).await.map_err(query_error)?;
    for row in &rows {
        if row.seq <= 0 || !row.occurred_at.is_finite() || row.occurred_at < 0.0 {
            return Err(StoreError::InconsistentState);
        }
        checked_fields(&row.content, &row.content_digest, row.format_version)?;
    }
    if rows.last().map(|row| row.seq) != Some(through) {
        return Err(StoreError::InconsistentState);
    }
    Ok(rows)
}

async fn append_marker(
    connection: &mut PgConnection,
    product_id: &str,
    marker: &ArchiveFact,
    fork_request_id: Option<&str>,
) -> Result<(), StoreError> {
    let inserted = query(
        "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at, format_version,
                              content, content_digest, product_id, fork_request_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    )
    .bind(&marker.session_id).bind(&marker.agent_id).bind(marker.seq).bind(&marker.kind)
    .bind(marker.source_key.as_deref()).bind(marker.occurred_at).bind(marker.format_version)
    .bind(&marker.content).bind(&marker.content_digest).bind(product_id).bind(fork_request_id)
    .execute(connection).await.map_err(query_error)?;
    if inserted.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn install_projection(
    connection: &mut PgConnection,
    target: Target<'_>,
    owner: &str,
    projection: ArchiveProjection<'_>,
    head: i64,
    revision: i64,
    new_agent: bool,
) -> Result<(), StoreError> {
    let state = projection.agent;
    if state.parent_agent_id.is_some() {
        return Err(StoreError::InconsistentState);
    }
    if new_agent {
        query(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                folded_through, journal_head, rev, agent_rev, inbox_rev)
             VALUES ($1, $2, $3, 'created', 'idle', $4, $4, $5, $5, 0)",
        )
        .bind(target.session_id).bind(target.agent_id).bind(owner).bind(head).bind(revision)
        .execute(&mut *connection).await.map_err(query_error)?;
    } else {
        for sql in [
            "DELETE FROM view_context WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
            "DELETE FROM view_timeline WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
            "DELETE FROM view_input_result WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
            "DELETE FROM view_review_input WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
        ] {
            query(sql)
                .bind(target.session_id)
                .bind(target.agent_id)
                .bind(owner)
                .execute(&mut *connection)
                .await
                .map_err(query_error)?;
        }
    }
    let config = state.config.as_ref().map(crate::store::journal::canonical_object);
    let inherited_subagents = state.encode_inherited_subagents()?;
    let config_sources = state.encode_config_sources();
    let reset_revision = (!new_agent).then_some(revision);
    let changed = query(
        "UPDATE view_agent SET status = 'idle', metadata = $4, folded_through = $5,
            -- The session allocation position never goes backwards (S-05): a
            -- rewind lowers this subject's own bound to $5, but positions other
            -- subjects already hold above it stay allocated.
            journal_head = GREATEST(journal_head, $5),
            rev = $6, agent_rev = $6,
            run_id = $7, step = $8, last_step_end_seq = $9, last_title = $10, started_at = $11, finished_at = $12,
            last_outcome = $13, last_reason = $14, last_completed = $15, config = $16, config_seq = $17,
            config_request_id = $18, config_occurred_at = $19, source_principal = $20,
            timeline_reset_rev = COALESCE($21, timeline_reset_rev), tool_sources = $22, inherited_subagents = $23,
            config_sources = $24::text::jsonb, rewind_seq = $25,
            open_model_seq = NULL, open_model_outcome = NULL, open_tools = NULL, last_model_transport = NULL,
            context_used = NULL, context_archive_seq = 0, compaction_archives = $26
         WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND parent_agent_id IS NULL",
    )
    .bind(target.session_id).bind(target.agent_id).bind(owner).bind(state.metadata).bind(head).bind(revision)
    .bind(state.run_id).bind(state.step).bind(state.last_step_end).bind(state.title.as_deref().map(str::as_bytes))
    .bind(state.started).bind(state.finished).bind(state.outcome).bind(state.reason).bind(state.completed)
    .bind(config).bind(state.config_seq).bind(state.config_request_id).bind(state.config_at).bind(state.source)
    .bind(reset_revision).bind(state.tool_sources.encode()?).bind(inherited_subagents)
    .bind(config_sources)
    .bind(state.rewind_seq)
    .bind(state.compaction_archives.encode()?)
    .execute(&mut *connection).await.map_err(query_error)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    let context = projection.context;
    if !context.is_empty() {
        let inserted = query(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, state, message, product_id)
             SELECT $1, $2, seq, idx, key, last_seq, state, message, $9
             FROM unnest($3::bigint[], $4::bigint[], $5::text[], $6::bigint[], $7::text[], $8::text[])
                 AS x(seq, idx, key, last_seq, state, message)",
        )
        .bind(target.session_id).bind(target.agent_id)
        .bind(context.iter().map(|entry| entry.seq).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.idx).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.last_seq).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.state()).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.message.as_deref()).collect::<Vec<_>>())
        .bind(owner)
        .execute(&mut *connection).await.map_err(query_error)?;
        if usize::try_from(inserted.rows_affected()).ok() != Some(context.len()) {
            return Err(StoreError::InconsistentState);
        }
    }
    super::tool_state::install(
        connection, owner, target.session_id, target.agent_id, &projection.tool_state, !new_agent,
    ).await?;
    let rev = unsigned(revision)?;
    // CF-30: each fact is projected with the mask of the step it belonged to,
    // frozen by the fold as it replayed the configuration in journal order.
    for (fact, mask) in projection.visible_facts.iter().zip(&projection.fact_masks) {
        if let Some(result) = crate::store::observe::input_result::rebuild(fact)? {
            super::input_result::record(connection, owner, target.session_id, target.agent_id, fact.seq, result).await?;
        }
        project_timeline_fact(
            connection,
            owner,
            TimelineFact {
                session_id: target.session_id,
                agent_id: target.agent_id,
                seq: unsigned(fact.seq)?,
                rev,
                run_id: fact.run_id.as_deref(),
                step: optional_unsigned(fact.step)?,
                kind: &fact.kind,
                content: &fact.content,
                occurred_at: fact.occurred_at,
            },
            state.parent_agent_id.is_none(),
            mask.as_ref(),
        )
        .await?;
    }
    Ok(())
}
