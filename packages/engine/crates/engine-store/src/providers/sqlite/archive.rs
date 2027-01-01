mod restore;

use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::store::{
    ArchiveError, ArchiveExpiryCursor, ArchivePurge,
    ArchiveSession, ArchiveStore, ArchiveTarget, ArchivedRun, ArchivedSession, StoreError,
    archive::{
        ARCHIVE_EXPIRY_PAGE, ArchiveFact, ArchiveInbox, ArchivePayload, ArchiveRequest,
        ArchiveScope, archive_replay_retention,
    },
    journal::checked_fields,
};

use super::{
    SqliteProvider, SqliteStore,
    background_process::abandon_session_processes,
    compaction::{record_compaction_input, restore_receipts},
    delivery::settle_delivery_for_archive,
    run::{Target, register_run_id},
    stop::close_current_run,
};

// Domain rejections are returned only before any mutation. Storage failures use
// the outer error to roll back the transaction, including any partial Run closure.
type Outcome<T> = Result<Result<T, ArchiveError>, StoreError>;

impl ArchiveStore for SqliteProvider {
    async fn archive_current(
        &self,
        request: ArchiveSession<'_>,
        request_id: &str,
    ) -> Result<ArchivedSession, ArchiveError> {
        let mut request = ArchiveRequest::try_from(request)?;
        request.target = request.target.with_request_id(request_id)?;
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| store.write(|tx| archive(tx, request)))
            .await?
    }

    async fn restore_current(
        &self,
        target: ArchiveTarget<'_>,
        request_id: &str,
    ) -> Result<Vec<String>, ArchiveError> {
        let target = ArchiveScope::try_from(target)?.with_request_id(request_id)?;
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| {
                let masks = store.masks.clone();
                store.write(|tx| unarchive(tx, &target, &masks))
            })
            .await?
    }

    async fn delete_current(
        &self,
        target: ArchiveTarget<'_>,
        allow_delete: bool,
    ) -> Result<Vec<String>, ArchiveError> {
        let target = ArchiveScope::try_from(target)?;
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| store.write(|tx| delete(tx, &target, allow_delete)))
            .await?
    }

    async fn purge_expired_archives(
        &self,
        after: Option<&ArchiveExpiryCursor>,
    ) -> Result<ArchivePurge, StoreError> {
        let after = after.cloned();
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| purge_page(store, after.as_ref()))
            .await
    }

    async fn reclaim_storage(&self) -> Result<(u32, u32), StoreError> {
        let permit = self.admissions.reserve()?;
        self.admissions.run(permit, |store| store.reclaim_storage()).await
    }
}

struct Block {
    agent_id: String,
    deadline: Option<f64>,
    packed: bool,
    revision: i64,
    /// Next-generation creation locator of the main agent's block.
    creation_request_id: Option<String>,
    creation_content_digest: Option<Vec<u8>>,
}

fn blocks(tx: &Transaction<'_>, product_id: &str, session: &str) -> Result<Vec<Block>, StoreError> {
    Ok(tx
        .prepare_cached(
            "SELECT agent_id, retention_until, payload IS NOT NULL, rev, creation_request_id, creation_content_digest
         FROM archive_block WHERE session_id = ?1 AND product_id = ?2 ORDER BY agent_id",
        )?
        .query_map(params![session, product_id], |row| {
            Ok(Block {
                agent_id: row.get(0)?,
                deadline: row.get(1)?,
                packed: row.get(2)?,
                revision: row.get(3)?,
                creation_request_id: row.get(4)?,
                creation_content_digest: row.get(5)?,
            })
        })?
        .collect::<Result<_, _>>()?)
}

struct ArchiveState {
    archived: Vec<Block>,
    owned: bool,
}

impl ArchiveState {
    fn cleared(&self) -> bool {
        !self.archived.is_empty() && self.archived.iter().all(|block| !block.packed)
    }
}

fn authorize(tx: &Transaction<'_>, scope: &ArchiveScope) -> Result<ArchiveState, StoreError> {
    let product = &scope.product;
    let (verified, hot): (bool, bool) = tx
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?2 AND status = 'enabled'
                                AND product_auth_version = ?3 AND product_key_version = ?4
                                AND ?5 > unixepoch('subsec')),
                EXISTS (SELECT 1 FROM view_agent WHERE session_id = ?1 AND product_id = ?2
                   AND parent_agent_id IS NULL AND creation_state = 'created')",
        )?
        .query_row(
            params![
                scope.session_id,
                product.id,
                product.auth_version,
                product.key_version,
                product.expires_at
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
    if !verified {
        return Err(StoreError::UnverifiedProduct);
    }
    let archived = blocks(tx, &product.id, &scope.session_id)?;
    let owned = hot || !archived.is_empty();
    Ok(ArchiveState { archived, owned })
}

struct HotAgent {
    agent_id: String,
    owner: String,
    status: String,
    created: bool,
    run_id: Option<String>,
    /// Committed upper bound of this subject's own facts at the time the
    /// agents were read, before any Run closure in this transaction.
    folded_through: i64,
    is_main: bool,
}

fn hot_agents(tx: &Transaction<'_>, product_id: &str, session: &str) -> Result<Vec<HotAgent>, StoreError> {
    Ok(tx
        .prepare_cached(
            "SELECT agent_id, product_id, status, creation_state = 'created', run_id, folded_through, parent_agent_id IS NULL
             FROM view_agent WHERE session_id = ?1 AND product_id = ?2 ORDER BY agent_id",
        )?
        .query_map(params![session, product_id], |row| {
            Ok(HotAgent {
                agent_id: row.get(0)?,
                owner: row.get(1)?,
                status: row.get(2)?,
                created: row.get(3)?,
                run_id: row.get(4)?,
                folded_through: row.get(5)?,
                is_main: row.get(6)?,
            })
        })?
        .collect::<Result<_, _>>()?)
}

fn owned_hot_agents(
    tx: &Transaction<'_>,
    scope: &ArchiveScope,
) -> Result<Vec<HotAgent>, StoreError> {
    let agents = hot_agents(tx, &scope.product.id, &scope.session_id)?;
    if agents.is_empty() {
        return Err(StoreError::InconsistentState);
    }
    Ok(agents)
}

fn current_archive_blockers(
    tx: &Transaction<'_>,
    scope: &ArchiveScope,
    agents: &[HotAgent],
) -> Result<Option<ArchiveError>, StoreError> {
    let session = &scope.session_id;
    let product = &scope.product.id;
    let (queued_input_count, has_open_work): (i64, bool) = tx.prepare_cached(
        concat!("SELECT (SELECT count(*) FROM inbox WHERE product_id = ?1 AND session_id = ?2),
                EXISTS (SELECT 1 FROM delivery_outbox WHERE product_id = ?1 AND session_id = ?2)
             OR EXISTS (SELECT 1 FROM background_process WHERE product_id = ?1 AND session_id = ?2)
             OR EXISTS (SELECT 1 FROM lease WHERE product_id = ?1 AND session_id = ?2
                        AND expires_at > ", super::database::comparison_now!(), ")"),
    )?.query_row(params![product, session], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let queued_input_count = u64::try_from(queued_input_count).map_err(|_| StoreError::InconsistentState)?;
    let mut query = tx.prepare_cached(
        "SELECT blocks FROM view_agent WHERE product_id = ?1 AND session_id = ?2
         AND blocks IS NOT NULL",
    )?;
    let mut rows = query.query(params![product, session])?;
    let mut pending_block_count = 0;
    let mut has_pending = false;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        let blocks = super::blocking::decode_pending(Some(&raw))?;
        has_pending = true;
        pending_block_count += crate::store::observe::external_waits::external_keys(&blocks).len() as u64;
    }
    let blocked = has_open_work || has_pending || queued_input_count != 0
        || agents.iter().any(|agent| agent.status != "idle" || !agent.created);
    Ok(blocked.then(|| ArchiveError::CurrentBlocked {
        activity: if agents.iter().any(|agent| agent.status == "running") { "running" } else { "idle" },
        pending_block_count,
        queued_input_count,
    }))
}

fn interrupted_runs(
    tx: &Transaction<'_>,
    session: &str,
    before: &[HotAgent],
) -> Result<Vec<ArchivedRun>, StoreError> {
    let mut terminal = tx.prepare_cached(
        "SELECT content, content_digest, format_version FROM journal
         WHERE session_id = ?1 AND agent_id = ?2 AND run_id = ?3 AND product_id = ?4 AND type = 'run.ended'
         AND seq > ?5
         ORDER BY seq DESC LIMIT 1",
    )?;
    before.iter().filter(|agent| agent.status == "running").map(|agent| {
        let run_id = agent.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
        let (content, digest, version): (String, String, i64) = terminal
            .query_row(params![session, agent.agent_id, run_id, agent.owner, agent.folded_through], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            }).optional()?.ok_or(StoreError::InconsistentState)?;
        let fields = checked_fields(&content, &digest, version)?;
        if fields.get("outcome").and_then(|raw| serde_json::from_str(raw.get()).ok()) != Some("interrupted") {
            return Err(StoreError::InconsistentState);
        }
        Ok(ArchivedRun { agent_id: agent.agent_id.clone(), run_id: run_id.to_owned() })
    }).collect()
}

fn database_time(connection: &Connection) -> Result<f64, StoreError> {
    let now: f64 = connection.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?;
    if !now.is_finite() || now < 0.0 {
        return Err(StoreError::InconsistentState);
    }
    Ok(now)
}

fn archive(tx: &Transaction<'_>, request: ArchiveRequest) -> Outcome<ArchivedSession> {
    let session = &request.target.session_id;
    let state = authorize(tx, &request.target)?;
    if !state.owned || state.cleared() {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    if let Some(request_id) = request.target.request_id.as_deref()
        && let Some(witness) = lifecycle_witness(tx, &request.target, &state, "session.archived", request_id)?
    {
        let retention_until = archive_replay_retention(&witness, request.close_active)?;
        return Ok(Ok(ArchivedSession {
            agents: session_agent_ids(tx, &request.target, &state)?,
            rows_packed: 0,
            retention_until,
            stopped: Vec::new(),
            abandoned_processes: Vec::new(),
        }));
    }
    if !state.archived.is_empty() {
        return Ok(Err(StoreError::InvalidIdentity.into()));
    }
    let mut agents = owned_hot_agents(tx, &request.target)?;
    let stopped = if request.close_active {
        // Apply the accepted snapshot first. Creation deliveries can add agents
        // and Stop deliveries can close Runs before the explicit closure pass.
        let settled_count =
            settle_delivery_for_archive(tx, &request.target.product.id, session, &request.holder)?;
        let settled_agents = if settled_count == 0 {
            None
        } else {
            Some(owned_hot_agents(tx, &request.target)?)
        };
        for agent in settled_agents.as_deref().unwrap_or(&agents)
            .iter().filter(|agent| agent.status == "running")
        {
            let target = Target { session_id: session, agent_id: &agent.agent_id };
            close_current_run(tx, target, &agent.owner, &request.holder)?;
        }
        let stopped = interrupted_runs(tx, session, &agents)?;
        if let Some(settled_agents) = settled_agents {
            agents = settled_agents;
        }
        stopped
    } else {
        if let Some(blocked) = current_archive_blockers(tx, &request.target, &agents)? {
            return Ok(Err(blocked));
        }
        Vec::new()
    };
    // This also releases lease claims on idle agents that never opened a Run.
    tx.prepare_cached("DELETE FROM lease WHERE session_id = ?1 AND product_id = ?2")?
        .execute(params![session, request.target.product.id])?;
    let abandoned_processes = if request.close_active {
        // All newly accepted deliveries are results of Stops in this transaction.
        settle_delivery_for_archive(tx, &request.target.product.id, session, &request.holder)?;
        let removed = abandon_session_processes(tx, &request.target.product.id, session)?;
        let unsettled: bool = tx.prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = ?1 AND product_id = ?2)
                 OR EXISTS (SELECT 1 FROM background_process WHERE session_id = ?1 AND product_id = ?2)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE session_id = ?1 AND product_id = ?2
                        AND (creation_state <> 'created' OR status <> 'idle'))",
        )?.query_row(params![session, request.target.product.id], |row| row.get(0))?;
        if unsettled {
            return Err(StoreError::InconsistentState);
        }
        removed
    } else {
        Vec::new()
    };
    let now = database_time(tx)?;
    let deadline = now + request.retention_seconds;
    if !deadline.is_finite() {
        // This branch follows possible Run mutations, so it must roll back.
        return Err(StoreError::InvalidIdentity);
    }
    let mut rows_packed = 0usize;
    for agent in &agents {
        let target = Target {
            session_id: session,
            agent_id: &agent.agent_id,
        };
        rows_packed = rows_packed
            .checked_add(pack_agent(
                tx,
                target,
                &agent.owner,
                now,
                deadline,
                request.close_active,
                request.target.request_id.as_deref().filter(|_| agent.is_main),
            )?)
            .ok_or(StoreError::InconsistentState)?;
    }
    // The session's write lock is still held.
    tx.prepare_cached("DELETE FROM inbox WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM journal WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM hook_boundary_position WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM run_identity WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM view_context WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM view_timeline WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM view_agent WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    tx.prepare_cached("DELETE FROM view_tool_state WHERE product_id = ?1 AND session_id = ?2")?
        .execute(params![request.target.product.id, session])?;
    Ok(Ok(ArchivedSession {
        agents: agents.into_iter().map(|agent| agent.agent_id).collect(),
        rows_packed,
        retention_until: Some(deadline),
        stopped,
        abandoned_processes,
    }))
}

const FACT_COLUMNS: &str = "session_id, agent_id, seq, type, run_id, step, source_key,
    occurred_at, format_version, content, content_digest, call_id, commit_first_seq, commit_revision,
    delivery_digest, imported";

fn pack_agent(
    tx: &Transaction<'_>,
    target: Target<'_>,
    owner: &str,
    now: f64,
    deadline: f64,
    quiet: bool,
    request_id: Option<&str>,
) -> Result<usize, StoreError> {
    let scope = params![target.session_id, target.agent_id, owner];
    let (head, revision, last_input_at, is_main): (i64, i64, Option<f64>, bool) = tx.prepare_cached(
        "SELECT folded_through, rev, last_input_at, parent_agent_id IS NULL FROM view_agent WHERE session_id = ?1 AND agent_id = ?2
           AND product_id = ?3 AND status = 'idle' AND open_model_seq IS NULL",
    )?.query_row(scope, |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?;
    let preceding = u64::try_from(head).map_err(|_| StoreError::InconsistentState)?;
    let seq = super::session_sequence::reserve(tx, owner, target.session_id, preceding, 1)? + 1;
    let seq = i64::try_from(seq).map_err(|_| StoreError::InconsistentState)?;
    let archive = ArchiveFact::archive(
        target.session_id, target.agent_id, seq, now, deadline, request_id, quiet,
    );
    insert_fact(tx, owner, &archive)?;
    let rows = tx
        .prepare_cached(&format!(
            "SELECT {FACT_COLUMNS} FROM journal
        WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 ORDER BY seq"
        ))?
        .query_map(params![target.session_id, target.agent_id, owner], super::rewind_fork::decode_fact)?
        .collect::<Result<_, _>>()?;
    let inbox = tx.prepare_cached(
        "SELECT i.session_id, i.agent_id, i.arrival, i.source_key, i.kind, i.title, i.body, i.wake,
                i.config, i.request_id, i.source_principal, i.metadata, i.received_at, i.attachments,
                i.compaction_intent, i.into_model_input, i.origin, i.requested_wake, i.input_format
         FROM inbox AS i
         WHERE i.session_id = ?1 AND i.agent_id = ?2 AND i.product_id = ?3 ORDER BY i.arrival",
    )?.query_map(params![target.session_id, target.agent_id, owner], |row| {
        let wake: bool = row.get(7)?;
        let requested_wake: Option<bool> = row.get(17)?;
        // Once wake is suppressed, keep its original value available for retries and intake.
        let requested_wake = requested_wake.or((quiet && wake).then_some(wake));
        Ok(ArchiveInbox {
            session_id: row.get(0)?, agent_id: row.get(1)?, arrival: row.get(2)?, source_key: row.get(3)?,
            kind: row.get(4)?, title: row.get(5)?, body: row.get(6)?, wake: wake && !quiet,
            config: row.get(8)?, request_id: row.get(9)?, source_principal: row.get(10)?, metadata: row.get(11)?,
            received_at: Some(row.get(12)?), attachments: row.get(13)?,
            compaction_intent: row.get(14)?, into_model_input: row.get(15)?,
            origin: row.get(16)?, requested_wake,
            input_format: Some(row.get(18)?),
        })
    })?.collect::<Result<_, _>>()?;
    let historical_rows = tx.prepare_cached(&format!(
        "SELECT {FACT_COLUMNS} FROM journal j
         WHERE j.session_id = ?1 AND j.product_id = ?3 AND EXISTS (
             SELECT 1 FROM view_agent main WHERE main.product_id = ?3 AND main.session_id = ?1
               AND main.agent_id = ?2 AND main.parent_agent_id IS NULL
         ) AND NOT EXISTS (
             SELECT 1 FROM view_agent a WHERE a.product_id = j.product_id
               AND a.session_id = j.session_id AND a.agent_id = j.agent_id
         ) ORDER BY j.seq",
    ))?.query_map(scope, super::rewind_fork::decode_fact)?
        .collect::<Result<_, _>>()?;
    let payload = ArchivePayload { rows, inbox, historical_rows, last_input_at };
    payload.validate(target.session_id, target.agent_id, deadline)?;
    // Carry the next-generation creation locator onto the block so a creation
    // retry still finds an archived session that exists. It is the main row's
    // own column (NULL for legacy `/v1`, subagent and forked-prefix rows), so
    // only the main agent's block gets it and nothing is re-derived here.
    let (creation_request_id, creation_content_digest): (Option<String>, Option<Vec<u8>>) = tx
        .prepare_cached(
            "SELECT creation_request_id, creation_content_digest FROM view_agent
             WHERE session_id = ?1 AND agent_id = ?2 AND parent_agent_id IS NULL
               AND product_id = ?3 AND creation_state = 'created'",
        )?
        .query_row(scope, |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?
        .unwrap_or_default();
    let fork_request_id: Option<String> = tx.prepare_cached(
        "SELECT json_extract(content, '$.request_id') FROM journal
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND type = 'session.forked'
           AND source_key = 'session-fork:' || session_id",
    )?.query_row(params![owner, target.session_id, target.agent_id], |row| row.get(0)).optional()?;
    tx.prepare_cached(
        "INSERT INTO archive_block (session_id, agent_id, product_id, creation_request_id,
                                   payload, retention_until, packed_at, rev, fork_request_id, creation_content_digest, is_main)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
    )?.execute(params![target.session_id, target.agent_id, owner, creation_request_id, payload.encode()?, deadline, now, revision, fork_request_id, creation_content_digest, is_main])?;
    Ok(payload.rows.len() + payload.historical_rows.len())
}

pub(super) fn insert_fact(tx: &Transaction<'_>, product_id: &str, fact: &ArchiveFact) -> Result<(), StoreError> {
    if fact.kind == "run.started" {
        let run_id = fact.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
        register_run_id(tx, product_id, &fact.session_id, run_id)?;
    }
    tx.prepare_cached(&format!(
        "INSERT INTO journal ({FACT_COLUMNS}, product_id) VALUES
        (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)"
    ))?
    .execute(params![
        fact.session_id,
        fact.agent_id,
        fact.seq,
        fact.kind,
        fact.run_id,
        fact.step,
        fact.source_key,
        fact.occurred_at,
        fact.format_version,
        fact.content,
        fact.content_digest,
        fact.call_id,
        fact.commit_first_seq,
        fact.commit_revision,
        fact.delivery_digest,
        fact.imported,
        product_id,
    ])?;
    if fact.kind == "session.created" && !fact.imported
        && let Some(key) = fact.source_key.as_deref()
    {
        super::delivery_facts::record_creation_identity(
            tx,
            product_id,
            Target { session_id: &fact.session_id, agent_id: &fact.agent_id },
            key,
            &crate::store::journal::creation_identity_digest(&fact.content),
        )?;
    }
    Ok(())
}

fn unarchive(
    tx: &Transaction<'_>,
    scope: &ArchiveScope,
    masks: &crate::store::step_mask::MaskState,
) -> Outcome<Vec<String>> {
    let session = &scope.session_id;
    let state = authorize(tx, scope)?;
    if !state.owned {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    if let Some(request_id) = scope.request_id.as_deref()
        && lifecycle_witness(tx, scope, &state, "session.restored", request_id)?.is_some()
    {
        return Ok(Ok(session_agent_ids(tx, scope, &state)?));
    }
    if state.archived.is_empty() || state.archived.iter().any(|block| !block.packed) {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    let now = database_time(tx)?;
    let mut bundles = Vec::with_capacity(state.archived.len());
    let mut head = 0;
    for block in state.archived {
        let payload = read_packed(tx, scope, &block)?;
        let archived_seq = payload
            .rows
            .last()
            .ok_or(StoreError::InconsistentState)?
            .seq;
        head = head.max(archived_seq);
        bundles.push((block, payload, archived_seq));
    }
    let mut agents = Vec::with_capacity(bundles.len());
    for (block, payload, archived_seq) in bundles {
        let target = Target { session_id: session, agent_id: &block.agent_id };
        head = head.checked_add(1).ok_or(StoreError::InconsistentState)?;
        let request_id = match scope.request_id.as_deref() {
            Some(id) if restore_targets_main(&payload, &scope.product.id)? => Some(id),
            _ => None,
        };
        let marker = ArchiveFact::restore(session, &block.agent_id, archived_seq, head, now, request_id)?;
        let revision = block
            .revision
            .checked_add(1)
            .filter(|rev| *rev > 0)
            .ok_or(StoreError::InconsistentState)?;
        for fact in payload.rows.iter().chain(&payload.historical_rows) {
            insert_fact(tx, &scope.product.id, fact)?;
        }
        insert_fact(tx, &scope.product.id, &marker)?;
        super::compaction::project_imported_archives(tx, &scope.product.id, &payload.historical_rows, revision)?;
        super::commit::replay::restore(tx, &scope.product.id, target, &payload.rows)?;
        restore_receipts(tx, target, &scope.product.id, &payload.rows)?;
        // Put the creation locator back on the main row, so the session keeps
        // answering its request number after a restore (and a second archive).
        restore::rebuild(
            tx,
            target,
            &scope.product.id,
            &payload.rows,
            marker.seq,
            revision,
            block.creation_request_id.as_deref(),
            block.creation_content_digest.as_deref(),
            payload.last_input_at,
            masks,
        )?;
        restore::rebuild_process_directory(tx, target, &scope.product.id, &payload, marker.seq)?;
        for fact in payload.rows.iter().filter(|fact| {
            !fact.imported && fact.kind == "input.received" && fact.run_id.is_some()
        }) {
            let content: Value = serde_json::from_str(&fact.content)
                .map_err(|_| StoreError::InconsistentState)?;
            if content["compaction_intent"] == true || content["input"]["kind"] == "compact" {
                record_compaction_input(
                    tx,
                    target,
                    &scope.product.id,
                    fact.run_id.as_deref().ok_or(StoreError::InconsistentState)?,
                    u64::try_from(fact.seq).map_err(|_| StoreError::InconsistentState)?,
                    &fact.content,
                    fact.format_version,
                )?;
            }
        }
        for item in payload.inbox {
            // A restored row keeps the time it first entered the inbox. A bundle
            // without one cannot be restored into this layout, which has no
            // separate receipt to hold it.
            let received_at = item.received_at.ok_or(StoreError::InconsistentState)?;
            tx.prepare_cached(
                "INSERT INTO inbox (arrival, session_id, agent_id, source_key, kind, title, body, wake,
                 config, request_id, source_principal, metadata, attachments, compaction_intent,
                 into_model_input, origin, requested_wake, received_at, input_format, product_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)",
            )?.execute(params![item.arrival, item.session_id, item.agent_id, item.source_key, item.kind,
                item.title, item.body, item.wake, item.config, item.request_id, item.source_principal,
                item.metadata, item.attachments, item.compaction_intent, item.into_model_input,
                item.origin, item.requested_wake, received_at, item.input_format.unwrap_or(1), scope.product.id])?;
        }
        agents.push(block.agent_id);
    }
    let updated = tx.prepare_cached(
        "UPDATE view_agent SET journal_head = ?2, process_directory_rev = ?2, process_directory_generation = ?2
         WHERE session_id = ?1 AND parent_agent_id IS NULL AND folded_through <= ?2 AND product_id = ?3",
    )?.execute(params![session, head, scope.product.id])?;
    if updated != 1 {
        return Err(StoreError::InconsistentState);
    }
    tx.prepare_cached("DELETE FROM archive_block WHERE session_id = ?1 AND product_id = ?2")?
        .execute(params![session, scope.product.id])?;
    Ok(Ok(agents))
}

fn restore_targets_main(payload: &ArchivePayload, product_id: &str) -> Result<bool, StoreError> {
    use crate::store::rewind_fork::{ForkOrigin, verified_content};

    let creation = payload.rows.first().ok_or(StoreError::InconsistentState)?;
    let archive = payload.rows.last().ok_or(StoreError::InconsistentState)?;
    let content = verified_content(creation)?;
    let main = content["parent_agent_id"].is_null();
    if archive.imported
        || (!main && verified_content(archive)?.get("request_id").is_some())
        || (main && (creation.seq != 1 || content["product_id"].as_str() != Some(product_id)))
        || (creation.imported && (!main || ForkOrigin::from_journal(&payload.rows)?.is_none()))
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(main)
}

fn read_packed(
    tx: &Transaction<'_>,
    scope: &ArchiveScope,
    block: &Block,
) -> Result<ArchivePayload, StoreError> {
    let raw: Vec<u8> = tx.prepare_cached(
        "SELECT CASE typeof(payload) WHEN 'text' THEN CAST(payload AS BLOB) ELSE payload END
         FROM archive_block WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3",
    )?.query_row(params![scope.session_id, block.agent_id, scope.product.id], |row| row.get(0))?;
    let payload = ArchivePayload::decode(&raw)?;
    payload.validate(
        &scope.session_id,
        &block.agent_id,
        block.deadline.ok_or(StoreError::InconsistentState)?,
    )?;
    Ok(payload)
}

fn session_agent_ids(
    tx: &Transaction<'_>,
    scope: &ArchiveScope,
    state: &ArchiveState,
) -> Result<Vec<String>, StoreError> {
    if state.archived.is_empty() {
        return Ok(owned_hot_agents(tx, scope)?.into_iter().map(|agent| agent.agent_id).collect());
    }
    Ok(state.archived.iter().map(|block| block.agent_id.clone()).collect())
}

fn lifecycle_witness(
    tx: &Transaction<'_>,
    scope: &ArchiveScope,
    state: &ArchiveState,
    kind: &str,
    request_id: &str,
) -> Result<Option<Value>, StoreError> {
    use crate::store::rewind_fork::verified_content;

    if state.archived.is_empty() {
        let fact = tx.prepare_cached(&format!(
            "SELECT {FACT_COLUMNS} FROM journal j
             WHERE product_id = ?1 AND session_id = ?2 AND type = ?3 AND imported = 0
               AND json_extract(content, '$.request_id') = ?4
               AND EXISTS (SELECT 1 FROM view_agent a
                   WHERE a.product_id = j.product_id AND a.session_id = j.session_id
                     AND a.agent_id = j.agent_id AND a.parent_agent_id IS NULL)",
        ))?.query_row(params![scope.product.id, scope.session_id, kind, request_id],
            super::rewind_fork::decode_fact).optional()?;
        return fact.as_ref().map(verified_content).transpose();
    }

    for block in state.archived.iter().filter(|block| block.packed) {
        let payload = read_packed(tx, scope, block)?;
        for fact in payload.rows.into_iter().filter(|fact| !fact.imported && fact.kind == kind) {
            let content = verified_content(&fact)?;
            if content["request_id"].as_str() == Some(request_id) {
                return Ok(Some(content));
            }
        }
    }
    Ok(None)
}

fn delete(tx: &Transaction<'_>, scope: &ArchiveScope, allowed: bool) -> Outcome<Vec<String>> {
    let state = authorize(tx, scope)?;
    if !state.owned || state.cleared() {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    if !allowed {
        return Ok(Err(ArchiveError::DeleteDisabled));
    }
    if state.archived.is_empty() {
        return Ok(Err(ArchiveError::SessionNotArchived));
    }
    clear_payloads(tx, &scope.product.id, &scope.session_id, &state.archived, false)?;
    Ok(Ok(state
        .archived
        .into_iter()
        .map(|block| block.agent_id)
        .collect()))
}

fn clear_payloads(
    tx: &Transaction<'_>,
    product_id: &str,
    session: &str,
    blocks: &[Block],
    expired_only: bool,
) -> Result<usize, StoreError> {
    let mut cleared = 0;
    for block in blocks {
        if !block.packed && block.deadline.is_none() {
            continue;
        }
        let deadline = block
            .deadline
            .filter(|deadline| deadline.is_finite())
            .ok_or(StoreError::InconsistentState)?;
        let changed = tx
            .prepare_cached(
                concat!("UPDATE archive_block SET payload = NULL, retention_until = NULL, creation_content_digest = NULL
             WHERE session_id = ?1 AND agent_id = ?2 AND payload IS NOT NULL
               AND retention_until = ?3 AND (NOT ?4 OR retention_until <= ", super::database::comparison_now!(), ")
               AND product_id = ?5"),
            )?
            .execute(params![session, block.agent_id, deadline, expired_only, product_id])?;
        if changed != 1 {
            return Err(StoreError::InconsistentState);
        }
        cleared += 1;
    }
    Ok(cleared)
}

fn purge_page(
    store: &mut SqliteStore,
    after: Option<&ArchiveExpiryCursor>,
) -> Result<ArchivePurge, StoreError> {
    let limit = i64::try_from(ARCHIVE_EXPIRY_PAGE).map_err(|_| StoreError::InconsistentState)?;
    let cursor = |row: &rusqlite::Row<'_>| {
        Ok(ArchiveExpiryCursor {
            retention_until: row.get(0)?,
            session_id: row.get(1)?,
            agent_id: row.get(2)?,
            product_id: Some(row.get(3)?),
        })
    };
    let candidates = {
        let connection = store.connection()?;
        if let Some(after) = after {
            connection
                .prepare_cached(
                    concat!("SELECT retention_until, session_id, agent_id, product_id FROM archive_block
                 WHERE payload IS NOT NULL AND retention_until <= ", super::database::comparison_now!(), "
                   AND (retention_until, session_id, agent_id, product_id) > (?1, ?2, ?3, ?4)
                 ORDER BY retention_until, session_id, agent_id, product_id LIMIT ?5"),
                )?
                .query_map(
                    params![
                        after.retention_until,
                        after.session_id,
                        after.agent_id,
                        after.product_id.as_deref().ok_or(StoreError::InvalidIdentity)?,
                        limit,
                    ],
                    cursor,
                )?
                .collect::<Result<Vec<_>, _>>()?
        } else {
            connection
                .prepare_cached(
                    concat!("SELECT retention_until, session_id, agent_id, product_id FROM archive_block
                 WHERE payload IS NOT NULL AND retention_until <= ", super::database::comparison_now!(), "
                 ORDER BY retention_until, session_id, agent_id, product_id LIMIT ?1"),
                )?
                .query_map([limit], cursor)?
                .collect::<Result<Vec<_>, _>>()?
        }
    };
    let mut result = ArchivePurge {
        next_cursor: (candidates.len() == ARCHIVE_EXPIRY_PAGE)
            .then(|| candidates[ARCHIVE_EXPIRY_PAGE - 1].clone()),
        ..ArchivePurge::default()
    };
    let mut visited = HashSet::new();
    for candidate in &candidates {
        let session = &candidate.session_id;
        let product_id = candidate.product_id.as_deref().ok_or(StoreError::InconsistentState)?;
        if !visited.insert((product_id, session)) {
            continue;
        }
        match store.write(|tx| {
            let current = blocks(tx, product_id, session)?;
            let now: f64 = tx.query_row(concat!("SELECT ", super::database::comparison_now!()), [], |row| row.get(0))?;
            if current
                .iter()
                .any(|block| !block.packed || block.deadline.is_none_or(|until| until > now))
            {
                return Ok(0);
            }
            clear_payloads(tx, product_id, session, &current, true)
        }) {
            Ok(count) => result.blocks_cleared += count,
            Err(_) => result.failed_sessions += 1,
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use rusqlite::params;

    use super::*;
    use crate::store::journal::{JOURNAL_FORMAT_VERSION, content_digest};

    const PRODUCT: &str = "guard-fixture";
    const SESSION: &str = "guard-session";
    const AGENT: &str = "m";
    const RUN: &str = "guard-run";

    fn fact(
        tx: &Transaction<'_>,
        seq: i64,
        kind: &str,
        run_id: Option<&str>,
        content: &str,
    ) -> Result<(), StoreError> {
        tx.execute(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, occurred_at,
                                 format_version, content, content_digest)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?8, ?9)",
            params![
                PRODUCT, SESSION, AGENT, seq, kind, run_id, JOURNAL_FORMAT_VERSION,
                content, content_digest(content),
            ],
        )?;
        Ok(())
    }

    /// One created, idle main row whose own facts end at `folded_through`,
    /// plus the Run end it already folded.
    fn seeded(folded_through: i64, end: (i64, &str)) -> (tempfile::TempDir, SqliteStore) {
        let directory = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&directory.path().join("guard.db")).unwrap();
        store
            .write(|tx| {
                tx.execute(
                    "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status, run_id,
                                             folded_through, journal_head, rev, agent_rev, inbox_rev)
                     VALUES (?1, ?2, ?3, 'created', 'running', ?4, ?5, ?5, 1, 1, 0)",
                    params![PRODUCT, SESSION, AGENT, RUN, folded_through],
                )?;
                fact(tx, 1, "session.created", None, r#"{"product_id":"guard-fixture"}"#)?;
                fact(tx, end.0, "run.ended", Some(RUN), &format!(r#"{{"outcome":"{}"}}"#, end.1))?;
                Ok(())
            })
            .unwrap();
        (directory, store)
    }

    fn running(folded_through: i64) -> HotAgent {
        HotAgent {
            agent_id: AGENT.to_owned(),
            owner: PRODUCT.to_owned(),
            status: "running".to_owned(),
            created: true,
            run_id: Some(RUN.to_owned()),
            folded_through,
            is_main: true,
        }
    }

    fn stopped(folded_through: i64) -> Result<Vec<ArchivedRun>, StoreError> {
        let (_directory, mut store) = seeded(folded_through, (folded_through, "interrupted"));
        store.write(|tx| interrupted_runs(tx, SESSION, &[running(folded_through)]))
    }

    /// A Run end the agent already folded is part of its committed history, not
    /// something this archive interrupted, so it must not be reported again.
    /// The shared session sequence always places a closure past the folded
    /// head, which is what keeps this guard out of every live path; the test
    /// reaches it by folding the end under the head on purpose.
    #[test]
    fn interrupted_runs_ignores_a_run_end_at_or_below_the_folded_head() {
        // The session's own creation fact holds seq 1, so the head is at least 2.
        for folded_through in [2, 5] {
            assert!(
                matches!(stopped(folded_through), Err(StoreError::InconsistentState)),
                "a folded run.ended (seq == folded_through == {folded_through}) must not be reported as stopped"
            );
        }
    }

    #[test]
    fn interrupted_runs_reports_a_run_end_above_the_folded_head() {
        let (_directory, mut store) = seeded(5, (7, "interrupted"));
        assert_eq!(
            store
                .write(|tx| interrupted_runs(tx, SESSION, &[running(5)]))
                .unwrap(),
            [ArchivedRun { agent_id: AGENT.to_owned(), run_id: RUN.to_owned() }]
        );
    }

    /// A row that is `idle` but still names an open step has not finished
    /// closing; packing it would archive a half-closed Run. The guard turns
    /// that row into a refusal instead of a block.
    #[test]
    fn pack_agent_refuses_an_idle_row_with_an_open_step() {
        let (_directory, mut store) = seeded(5, (5, "interrupted"));
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE view_agent SET status = 'idle', run_id = NULL, open_model_seq = 3
                     WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
                    params![PRODUCT, SESSION, AGENT],
                )?;
                Ok(())
            })
            .unwrap();
        let packed = store.write(|tx| {
            pack_agent(
                tx,
                Target { session_id: SESSION, agent_id: AGENT },
                PRODUCT,
                1.0,
                600.0,
                false,
                None,
            )
        });
        assert!(
            matches!(&packed, Err(StoreError::Backend(_))),
            "an idle row with open_model_seq set must refuse to pack: {packed:?}"
        );
        let open: Option<i64> = store
            .connection()
            .unwrap()
            .query_row(
                "SELECT open_model_seq FROM view_agent WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
                params![PRODUCT, SESSION, AGENT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(open, Some(3), "a refused pack leaves the row as it was");
    }

    #[test]
    fn pack_agent_packs_an_idle_row_without_an_open_step() {
        let (_directory, mut store) = seeded(5, (5, "interrupted"));
        store
            .write(|tx| {
                tx.execute(
                    "UPDATE view_agent SET status = 'idle', run_id = NULL WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
                    params![PRODUCT, SESSION, AGENT],
                )?;
                Ok(())
            })
            .unwrap();
        let rows = store
            .write(|tx| {
                pack_agent(
                    tx,
                    Target { session_id: SESSION, agent_id: AGENT },
                    PRODUCT,
                    1.0,
                    600.0,
                    false,
                    None,
                )
            })
            .unwrap();
        assert!(rows >= 2, "the folded run.ended and the archive marker are both packed: {rows}");
    }
}
