//! SQLite keeps history admission, journal writes, and projection publication under one write lock.

use rusqlite::{OptionalExtension, Row, Transaction, params};

use crate::store::{
    StoreError,
    admission::VerifiedProduct,
    archive::{ArchiveFact, ArchivePayload, restore::ArchiveProjection},
    journal::checked_fields,
    rewind_fork::{
        ForkOrigin, ForkOutcome, RewindCommit,
        RewindForkError, RewindForkStore, RewindRejection, RewindRequest, TimelineReset,
        SessionFork, SessionForkRequest, SessionRewind, inherited_subagents,
        rewind_target, session_fork_source_key,
    },
};

use super::{
    SqliteProvider,
    archive::insert_fact,
    database::{comparison_now, require_product_unarchived},
    observe::{TimelineFact, project_timeline_fact},
    run::Target,
};

// Domain rejections are only returned from read-only gates. Any error after the
// first mutation is an outer error, causing SQLite to roll back the whole batch.
type Outcome<T> = Result<Result<T, RewindForkError>, StoreError>;

impl RewindForkStore for SqliteProvider {
    async fn rewind_session(&self, request: SessionRewind<'_>) -> Result<RewindCommit, RewindForkError> {
        let request = RewindRequest::from_checkpoint(request)?;
        let slot = self.admissions.reserve()?;
        self.admissions
            .run(slot, move |store| {
                let masks = store.masks.clone();
                store.write(|tx| rewind(tx, request, &masks))
            })
            .await?
    }

    async fn fork_session(&self, request: SessionFork<'_>) -> Result<ForkOutcome, RewindForkError> {
        let request = SessionForkRequest::try_from(request)?;
        let slot = self.admissions.reserve()?;
        self.admissions
            .run(slot, move |store| {
                let masks = store.masks.clone();
                store.write(|tx| fork_current(tx, &request, &masks))
            })
            .await?
    }
}

fn fork_current(
    tx: &Transaction<'_>,
    request: &SessionForkRequest,
    masks: &crate::store::step_mask::MaskState,
) -> Outcome<ForkOutcome> {
    verify_product(tx, &request.product)?;
    let product = &request.product.id;
    if let Some(fact) = tx.prepare_cached(&format!(
        "SELECT {FACT_COLUMNS} FROM journal
         WHERE product_id = ?1 AND type = 'session.forked'
           AND source_key = 'session-fork:' || session_id
           AND json_extract(content, '$.request_id') = ?2",
    ))?.query_row(params![product, request.request_id], decode_fact).optional()? {
        return Ok(Ok(request.replay(&fact)?));
    }
    let archived: Option<Vec<u8>> = tx.prepare_cached(
        "SELECT payload FROM archive_block WHERE product_id = ?1 AND fork_request_id = ?2
           AND payload IS NOT NULL",
    )?.query_row(params![product, request.request_id], |row| row.get(0)).optional()?;
    if let Some(archived) = archived {
        let payload = ArchivePayload::decode(&archived)?;
        let fact = payload.rows.iter()
            .find(|fact| fact.kind == "session.forked"
                && fact.source_key.as_deref() == Some(&format!("session-fork:{}", fact.session_id)))
            .ok_or(StoreError::InconsistentState)?;
        return Ok(Ok(request.replay(fact)?));
    }

    let session = &request.source_session_id;
    match require_product_unarchived(tx, product, session) {
        Ok(()) => {}
        Err(StoreError::SessionArchived) => return Ok(Err(RewindForkError::SessionNotFound)),
        Err(error) => return Err(error),
    }
    let Some(agent) = main_agent(tx, product, session)? else {
        return Ok(Err(RewindForkError::SessionNotFound));
    };
    let source = Target { session_id: session, agent_id: &agent };
    if !terminal_at(tx, source, product, request.through)?
        || inside_dead_zone(tx, source, product, request.through)?
    {
        return Ok(Err(RewindForkError::NotABoundary));
    }
    let seq = request.through.checked_add(1).ok_or(StoreError::InconsistentState)?;
    let target_session = super::admission::fresh_unmarked_session_id(tx)?;
    let target = Target { session_id: &target_session, agent_id: &agent };
    let now = tx.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?;
    let prefix = read_session_prefix(tx, product, session, request.through)?;
    let (mut main, mut historical): (Vec<_>, Vec<_>) =
        prefix.into_iter().partition(|fact| fact.agent_id == agent);
    let marker = fact_by_source(tx, source, product, &session_fork_source_key(session))?;
    let origin = marker.as_ref().map(ForkOrigin::read).transpose()?;
    let inherited = match inherited_subagents(session, &main, origin.as_ref()) {
        Ok(inherited) => inherited,
        Err(RewindForkError::Store(error)) => return Err(error),
        Err(error) => return Ok(Err(error)),
    };
    for fact in main.iter_mut().chain(&mut historical) {
        fact.session_id.clone_from(&target_session);
        fact.imported = true;
    }
    main.push(request.marker(&target_session, &agent, seq, now, inherited));
    let factory = masks.factory();
    let projection = ArchiveProjection::fold_with_masks(product, &main, factory.as_ref())?;
    for fact in historical.iter().chain(&main) {
        insert_fact(tx, product, fact)?;
    }
    // A fork creates a session under a new id: nothing was cached for it.
    masks.forget_session(target.session_id);
    install_projection(tx, target, product, projection, seq, 1, true)?;
    super::compaction::project_imported_archives(tx, product, &historical, 1)?;
    Ok(Ok(ForkOutcome::Forked {
        session_id: target_session,
        agent_id: agent,
        copied_rows: unsigned(request.through)?,
        up_to_seq: unsigned(request.through)?,
    }))
}

fn read_session_prefix(
    tx: &Transaction<'_>,
    product: &str,
    session: &str,
    through: i64,
) -> Result<Vec<ArchiveFact>, StoreError> {
    let mut query = tx.prepare_cached(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE product_id = ?1 AND session_id = ?2
         AND seq <= ?3 ORDER BY seq",
    ))?;
    let rows = query.query_map(params![product, session, through], decode_fact)?;
    let mut prefix = Vec::new();
    for (expected, row) in (1..=through).zip(rows) {
        let row = row?;
        if row.seq != expected || !row.occurred_at.is_finite() || row.occurred_at < 0.0 {
            return Err(StoreError::InconsistentState);
        }
        checked_fields(&row.content, &row.content_digest, row.format_version)?;
        prefix.push(row);
    }
    if prefix.last().map(|row| row.seq) != Some(through) {
        return Err(StoreError::InconsistentState);
    }
    Ok(prefix)
}

fn rewind(
    tx: &Transaction<'_>,
    mut request: RewindRequest,
    masks: &crate::store::step_mask::MaskState,
) -> Outcome<RewindCommit> {
    verify_product(tx, &request.product)?;
    let product = &request.product.id;
    require_product_unarchived(tx, product, &request.session_id)?;
    let Some(agent_id) = main_agent(tx, product, &request.session_id)? else {
        return Ok(Err(RewindForkError::SessionNotFound));
    };
    request.agent_id = agent_id;
    let target = Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    };
    let Some(agent) = requested_agent(tx, target, product)? else {
        return Err(StoreError::AgentNotFound);
    };
    if agent.owner != request.product.id {
        return Err(StoreError::AgentNotFound);
    }
    verify_creation(tx, target, &agent)?;
    if agent.parent.is_some() {
        return Ok(Err(rejected(RewindRejection::Subagent)));
    }

    // Duplicate witness lookup precedes liveness checks. Even a dead marker
    // proves the original request committed, but only for the exact target.
    if let Some(existing) = fact_by_source(tx, target, product, &request.source_key)? {
        return Ok(Err(RewindForkError::RewindRejected {
            reason: RewindRejection::Duplicate,
            receipt: request.replayed_receipt(&existing)?,
        }));
    }

    // SQLite BEGIN IMMEDIATE serializes this read with both lease acquisition
    // and execution writes, including a lease held before run.started exists.
    if agent.status != "idle" || active_lease(tx, target, &agent.owner)? {
        return Ok(Err(RewindForkError::AgentBusy));
    }
    if has_pending_work(tx, target, product)? {
        return Ok(Err(RewindForkError::AgentBusy));
    }
    let Ok(to_seq) = i64::try_from(request.to_seq) else {
        return Ok(Err(rejected(RewindRejection::NotABoundary)));
    };
    if to_seq != 0 && !terminal_at(tx, target, product, to_seq)? {
        return Ok(Err(rejected(RewindRejection::NotABoundary)));
    }
    if inside_dead_zone(tx, target, product, to_seq)? {
        return Ok(Err(rejected(RewindRejection::DeadZone)));
    }
    let head = journal_head(tx, target, product)?;
    if head != agent.head || head < 1 {
        return Err(StoreError::InconsistentState);
    }
    let revision = agent
        .rev
        .checked_add(1)
        .filter(|rev| *rev > 0)
        .ok_or(StoreError::InconsistentState)?;
    let mut rows = verified_prefix(tx, target, product, head)?;
    let seq = i64::try_from(super::session_sequence::reserve(tx, &request.product.id, target.session_id, unsigned(head)?, 1)? + 1)
        .map_err(|_| StoreError::InconsistentState)?;
    let now = tx.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?;
    rows.push(request.marker(seq, now));
    let factory = masks.factory();
    let projection = ArchiveProjection::fold_with_masks(&request.product.id, &rows, factory.as_ref())?;
    insert_fact(tx, &request.product.id, rows.last().ok_or(StoreError::InconsistentState)?)?;
    // A rewind hides part of the history and rebuilds the rest: the sequences
    // of the rebuilt rows can name other configurations than before.
    masks.forget_session(target.session_id);
    install_projection(
        tx,
        target,
        &request.product.id,
        projection,
        seq,
        revision,
        false,
    )?;
    Ok(Ok(RewindCommit {
        receipt: request.receipt(seq)?,
        timeline_reset: TimelineReset { revision },
    }))
}

fn rejected(reason: RewindRejection) -> RewindForkError {
    RewindForkError::RewindRejected {
        reason,
        receipt: None,
    }
}

fn has_pending_work(tx: &Transaction<'_>, target: Target<'_>, product: &str) -> Result<bool, StoreError> {
    Ok(tx.prepare_cached(
        "SELECT blocks IS NOT NULL OR EXISTS (
             SELECT 1 FROM inbox WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3
         ) FROM view_agent WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
    )?.query_row(params![product, target.session_id, target.agent_id], |row| row.get(0))?)
}

fn verify_product(tx: &Transaction<'_>, product: &VerifiedProduct) -> Result<(), StoreError> {
    let current = tx
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?1 AND status = 'enabled'
         AND product_auth_version = ?2 AND product_key_version = ?3 AND unixepoch('subsec') < ?4)",
        )?
        .query_row(
            params![
                product.id,
                product.auth_version,
                product.key_version,
                product.expires_at
            ],
            |row| row.get(0),
        )?;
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
}

fn requested_agent(tx: &Transaction<'_>, target: Target<'_>, product: &str) -> Result<Option<Agent>, StoreError> {
    Ok(tx
        .prepare_cached(
            "SELECT product_id, parent_agent_id, status, folded_through, rev FROM view_agent
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND creation_state = 'created'",
        )?
        .query_row(params![target.session_id, target.agent_id, product], |row| {
            Ok(Agent {
                owner: row.get(0)?,
                parent: row.get(1)?,
                status: row.get(2)?,
                head: row.get(3)?,
                rev: row.get(4)?,
            })
        })
        .optional()?)
}

fn main_agent(tx: &Transaction<'_>, product: &str, session: &str) -> Result<Option<String>, StoreError> {
    Ok(tx.prepare_cached(
        "SELECT agent_id FROM view_agent WHERE session_id = ?1 AND product_id = ?2 AND parent_agent_id IS NULL AND creation_state = 'created'",
    )?.query_row(params![session, product], |row| row.get(0)).optional()?)
}

fn verify_creation(
    tx: &Transaction<'_>,
    target: Target<'_>,
    agent: &Agent,
) -> Result<(), StoreError> {
    let first: i64 = tx.prepare_cached(
        "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 ORDER BY seq LIMIT 1",
    )?.query_row(params![target.session_id, target.agent_id, agent.owner], |row| row.get(0))
        .optional()?.ok_or(StoreError::InconsistentState)?;
    let fact = fact_at(tx, target, &agent.owner, first)?
        .filter(|fact| fact.kind == "session.created" && (first == 1 || agent.parent.is_some()))
        .ok_or(StoreError::InconsistentState)?;
    let fields = checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
    let field = |name| {
        fields.get(name).map_or(Ok(None), |raw| {
            serde_json::from_str::<Option<String>>(raw.get())
                .map_err(|_| StoreError::InconsistentState)
        })
    };
    if field("parent_agent_id")? != agent.parent
        || if agent.parent.is_none() {
            field("product_id")?.as_deref() != Some(&agent.owner)
        } else {
            field("product_id")?.is_some_and(|owner| owner != agent.owner)
        }
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn active_lease(tx: &Transaction<'_>, target: Target<'_>, product_id: &str) -> Result<bool, StoreError> {
    Ok(tx.prepare_cached(concat!(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = ?2
                        AND product_id = ?3 AND expires_at > ", comparison_now!(), ")",
    ))?.query_row(params![target.session_id, target.agent_id, product_id], |row| row.get(0))?)
}

const FACT_COLUMNS: &str = "session_id, agent_id, seq, type, run_id, step, source_key,
    occurred_at, format_version, content, content_digest, call_id, commit_first_seq, commit_revision,
    delivery_digest, imported";

pub(super) fn decode_fact(row: &Row<'_>) -> rusqlite::Result<ArchiveFact> {
    Ok(ArchiveFact {
        session_id: row.get(0)?,
        agent_id: row.get(1)?,
        seq: row.get(2)?,
        kind: row.get(3)?,
        run_id: row.get(4)?,
        step: row.get(5)?,
        source_key: row.get(6)?,
        occurred_at: row.get(7)?,
        format_version: row.get(8)?,
        content: row.get(9)?,
        content_digest: row.get(10)?,
        call_id: row.get(11)?,
        commit_first_seq: row.get(12)?,
        commit_revision: row.get(13)?,
        delivery_digest: row.get(14)?,
        imported: row.get(15)?,
    })
}

fn fact_at(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product: &str,
    seq: i64,
) -> Result<Option<ArchiveFact>, StoreError> {
    Ok(tx.prepare_cached(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq = ?3 AND product_id = ?4",
    ))?.query_row(params![target.session_id, target.agent_id, seq, product], decode_fact).optional()?)
}

fn fact_by_source(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product: &str,
    key: &str,
) -> Result<Option<ArchiveFact>, StoreError> {
    Ok(tx
        .prepare_cached(&format!(
            "SELECT {FACT_COLUMNS} FROM journal INDEXED BY journal_source_key
         WHERE session_id = ?1 AND agent_id = ?2 AND source_key IS NOT NULL AND imported = 0 AND source_key = ?3 AND product_id = ?4",
        ))?
        .query_row(
            params![target.session_id, target.agent_id, key, product],
            decode_fact,
        )
        .optional()?)
}

fn terminal_at(tx: &Transaction<'_>, target: Target<'_>, product: &str, seq: i64) -> Result<bool, StoreError> {
    let Some(fact) = fact_at(tx, target, product, seq)? else {
        return Ok(false);
    };
    checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
    Ok(fact.kind == "run.ended")
}

fn inside_dead_zone(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product: &str,
    seq: i64,
) -> Result<bool, StoreError> {
    let mut query = tx.prepare_cached(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE session_id = ?1 AND agent_id = ?2
         AND type = 'session.rewound' AND seq > ?3 AND product_id = ?4 ORDER BY seq",
    ))?;
    let rows = query.query_map(
        params![target.session_id, target.agent_id, seq, product],
        decode_fact,
    )?;
    let mut covered = false;
    for row in rows {
        covered |= rewind_target(&row?)? < seq;
    }
    Ok(covered)
}

fn journal_head(tx: &Transaction<'_>, target: Target<'_>, product: &str) -> Result<i64, StoreError> {
    Ok(tx
        .prepare_cached(
            "SELECT COALESCE(MAX(seq), 0) FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
        )?
        .query_row(params![target.session_id, target.agent_id, product], |row| {
            row.get(0)
        })?)
}

fn verified_prefix(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product: &str,
    through: i64,
) -> Result<Vec<ArchiveFact>, StoreError> {
    let mut query = tx.prepare_cached(&format!(
        "SELECT {FACT_COLUMNS} FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq <= ?3 AND product_id = ?4 ORDER BY seq",
    ))?;
    let rows = query.query_map(
        params![target.session_id, target.agent_id, through, product],
        decode_fact,
    )?;
    let mut verified = Vec::new();
    let mut previous = 0;
    for row in rows {
        let row = row?;
        if row.seq <= previous || (previous == 0 && row.seq != 1)
            || !row.occurred_at.is_finite() || row.occurred_at < 0.0
        {
            return Err(StoreError::InconsistentState);
        }
        checked_fields(&row.content, &row.content_digest, row.format_version)?;
        previous = row.seq;
        verified.push(row);
    }
    if verified.last().map(|fact| fact.seq) != Some(through) {
        return Err(StoreError::InconsistentState);
    }
    Ok(verified)
}

fn install_projection(
    tx: &Transaction<'_>,
    target: Target<'_>,
    owner: &str,
    projection: ArchiveProjection<'_>,
    head: i64,
    revision: i64,
    new_agent: bool,
) -> Result<(), StoreError> {
    let agent = projection.agent;
    if agent.parent_agent_id.is_some() {
        return Err(StoreError::InconsistentState);
    }
    if new_agent {
        tx.prepare_cached(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                folded_through, journal_head, rev, agent_rev, inbox_rev)
             VALUES (?1, ?2, ?3, 'created', 'idle', ?4, ?4, ?5, ?5, 0)",
        )?.execute(params![target.session_id, target.agent_id, owner, head, revision])?;
    } else {
        tx.prepare_cached("DELETE FROM view_context WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
            .execute(params![target.session_id, target.agent_id, owner])?;
        tx.prepare_cached("DELETE FROM view_timeline WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
            .execute(params![target.session_id, target.agent_id, owner])?;
        tx.prepare_cached("DELETE FROM view_input_result WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
            .execute(params![target.session_id, target.agent_id, owner])?;
        tx.prepare_cached("DELETE FROM view_review_input WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
            .execute(params![target.session_id, target.agent_id, owner])?;
    }
    let config = agent.config.as_ref().map(crate::store::journal::canonical_object);
    // Update in place so the retained Inbox references and its document revision stay intact.
    let reset_revision = (!new_agent).then_some(revision);
    let changed = tx.prepare_cached(
        "UPDATE view_agent SET status = 'idle', metadata = ?4, folded_through = ?5, rev = ?6, agent_rev = ?6,
            run_id = ?7, step = ?8, last_step_end_seq = ?9, last_title = ?10, started_at = ?11, finished_at = ?12,
            last_outcome = ?13, last_reason = ?14, last_completed = ?15, config = ?16, config_seq = ?17,
            config_request_id = ?18, config_occurred_at = ?19, source_principal = ?20,
            timeline_reset_rev = COALESCE(?21, timeline_reset_rev), tool_sources = ?22,
            inherited_subagents = ?23, config_sources = ?24, rewind_seq = ?25,
            open_model_seq = NULL, open_model_outcome = NULL, open_tools = NULL, last_model_transport = NULL,
            context_used = NULL, context_archive_seq = 0, compaction_archives = ?26
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND parent_agent_id IS NULL",
    )?.execute(params![target.session_id, target.agent_id, owner, agent.metadata, head, revision,
        agent.run_id, agent.step, agent.last_step_end, agent.title, agent.started, agent.finished,
        agent.outcome, agent.reason, agent.completed, config, agent.config_seq, agent.config_request_id,
        agent.config_at, agent.source, reset_revision, agent.tool_sources.encode()?,
        agent.encode_inherited_subagents()?, agent.encode_config_sources(), agent.rewind_seq,
        agent.compaction_archives.encode()?])?;
    if changed != 1 {
        return Err(StoreError::InconsistentState);
    }
    super::tool_state::install(tx, owner, target.session_id, target.agent_id, &projection.tool_state, !new_agent)?;
    let mut insert_context = tx.prepare_cached(
        "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, state, message, product_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
    )?;
    for entry in projection.context {
        insert_context.execute(params![
            target.session_id,
            target.agent_id,
            entry.seq,
            entry.idx,
            entry.key,
            entry.last_seq,
            entry.state(),
            entry.message.as_deref(),
            owner,
        ])?;
    }
    let rev = unsigned(revision)?;
    // CF-30: each fact is projected with the mask of the step it belonged to,
    // frozen by the fold as it replayed the configuration in journal order.
    for (fact, mask) in projection.visible_facts.iter().zip(&projection.fact_masks) {
        if let Some(result) = crate::store::observe::input_result::rebuild(fact)? {
            super::input_result::record(tx, owner, target.session_id, target.agent_id, fact.seq, result)?;
        }
        project_timeline_fact(
            tx,
            owner,
            TimelineFact {
                session_id: target.session_id,
                agent_id: target.agent_id,
                seq: unsigned(fact.seq)?,
                rev,
                run_id: fact.run_id.as_deref(),
                step: fact.step.map(unsigned).transpose()?,
                kind: &fact.kind,
                content: &fact.content,
                occurred_at: fact.occurred_at,
            },
            mask.as_ref(),
        )?;
    }
    Ok(())
}

fn unsigned(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::InconsistentState)
}
