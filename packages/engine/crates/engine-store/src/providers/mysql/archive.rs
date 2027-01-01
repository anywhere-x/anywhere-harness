use std::collections::HashSet;

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests;

use serde_json::Value;
use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar, row::Row};
use sqlx_mysql::{MySql, MySqlConnection, MySqlRow};

use crate::store::{
    ArchiveError, ArchiveExpiryCursor, ArchivePurge,
    ArchiveSession, ArchiveStore, ArchiveTarget, ArchivedRun, ArchivedSession, StoreError,
    archive::{
        ARCHIVE_EXPIRY_PAGE, ArchiveFact, ArchiveInbox, ArchivePayload, ArchiveRequest,
        ArchiveScope, archive_replay_retention,
        restore::{ArchiveProjection, ProcessDirectoryFact, process_directory_facts},
    },
    journal::checked_fields,
};

use super::{
    admission::product_predicate,
    background_process::abandon_session_processes,
    compaction::{record_compaction_input, restore_receipts},
    database::{Checkout, MysqlProvider, WriteStage, backend, comparison_now},
    delivery::settle_delivery_for_archive,
    observe::{TimelineFact, project_timeline_fact},
    run_facts::WriteLimits,
    run_state::{Target, db_time, sql_sequence, unsigned},
    stop::close_current_run,
};

impl ArchiveStore for MysqlProvider {
    async fn archive_current(
        &self,
        request: ArchiveSession<'_>,
        request_id: &str,
    ) -> Result<ArchivedSession, ArchiveError> {
        let mut request = ArchiveRequest::try_from(request)?;
        request.target = request.target.with_request_id(request_id)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(&request.target.session_id).await?;
            let result = archive(&mut conn, &request).await;
            finish(conn, result, &mut stage).await
        }).await;
        stage.classify(result)?
    }

    async fn restore_current(
        &self,
        target: ArchiveTarget<'_>,
        request_id: &str,
    ) -> Result<Vec<String>, ArchiveError> {
        let scope = ArchiveScope::try_from(target)?.with_request_id(request_id)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(&scope.session_id).await?;
            let result = unarchive(&mut conn, &scope, &self.masks).await;
            finish(conn, result, &mut stage).await
        }).await;
        stage.classify(result)?
    }

    async fn delete_current(
        &self,
        target: ArchiveTarget<'_>,
        allow_delete: bool,
    ) -> Result<Vec<String>, ArchiveError> {
        let scope = ArchiveScope::try_from(target)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(&scope.session_id).await?;
            let result = delete(&mut conn, &scope, allow_delete).await;
            finish(conn, result, &mut stage).await
        }).await;
        stage.classify(result)?
    }

    async fn purge_expired_archives(
        &self,
        after: Option<&ArchiveExpiryCursor>,
    ) -> Result<ArchivePurge, StoreError> {
        let candidates = self
            .bounded(async {
                let mut conn = self.checkout().await?;
                expiry_candidates(&mut conn, after).await
            })
            .await?;
        let mut result = ArchivePurge {
            next_cursor: (candidates.len() == ARCHIVE_EXPIRY_PAGE)
                .then(|| candidates[ARCHIVE_EXPIRY_PAGE - 1].clone()),
            ..ArchivePurge::default()
        };
        let mut visited = HashSet::new();
        for candidate in &candidates {
            let session = candidate.session_id.as_str();
            let product_id = candidate.product_id.as_deref().ok_or(StoreError::InconsistentState)?;
            if !visited.insert((session, product_id)) {
                continue;
            }
            let mut stage = WriteStage::default();
            let cleared = self.bounded(async {
                    let mut conn = self.begin_locked(session).await?;
                    let current = blocks(&mut conn, session, product_id).await?;
                    let now = comparison_time(&mut conn).await?;
                    if current.iter().any(|block| {
                        !block.packed || block.deadline.is_none_or(|until| until > now)
                    }) {
                        return Ok(0);
                    }
                    let cleared = clear_payloads(&mut conn, session, product_id, &current, true).await?;
                    stage.commit(conn, cleared != 0).await?;
                    Ok(cleared)
                }).await;
            match stage.classify(cleared) {
                Ok(count) => result.blocks_cleared += count,
                Err(_) => result.failed_sessions += 1,
            }
        }
        Ok(result)
    }
}

// An error drops the checkout, whose rollback also discards any active Run closure.
async fn finish<T>(
    conn: Checkout,
    result: Result<(T, bool), ArchiveError>,
    stage: &mut WriteStage,
) -> Result<Result<T, ArchiveError>, StoreError> {
    match result {
        Ok((value, wrote)) => {
            stage.commit(conn, wrote).await?;
            Ok(Ok(value))
        }
        Err(ArchiveError::Store(error)) => Err(error),
        Err(error) => Ok(Err(error)),
    }
}

struct Block {
    agent_id: String,
    owner: Option<String>,
    deadline: Option<f64>,
    packed: bool,
    revision: i64,
    /// The main row's creation locator, carried at pack time. Only the main
    /// agent's block has one; it goes back onto the hot row at restore.
    creation_request_id: Option<String>,
    creation_content_digest: Option<Vec<u8>>,
}

async fn blocks(conn: &mut MySqlConnection, session: &str, product_id: &str) -> Result<Vec<Block>, StoreError> {
    type BlockRow = (String, Option<String>, Option<f64>, bool, i64, Option<String>, Option<Vec<u8>>);
    let rows = query_as::<_, BlockRow>(
        "SELECT agent_id COLLATE utf8mb4_0900_ai_ci, product_id COLLATE utf8mb4_0900_ai_ci,
                retention_until, payload IS NOT NULL, rev,
                creation_request_id COLLATE utf8mb4_0900_ai_ci, creation_content_digest
         FROM archive_block WHERE session_id = ? AND product_id = ? ORDER BY archive_block.agent_id FOR UPDATE",
    )
    .bind(session)
    .bind(product_id)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    Ok(rows
        .into_iter()
        .map(|(agent_id, owner, deadline, packed, revision, creation_request_id, creation_content_digest)| Block {
            agent_id,
            owner,
            deadline,
            packed,
            revision,
            creation_request_id,
            creation_content_digest,
        })
        .collect())
}

async fn authorize(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
) -> Result<Vec<Block>, ArchiveError> {
    let product = &scope.product;
    let (hot_owned,): (bool,) = query_as(concat!(
        "SELECT (a.product_id = p.id) IS TRUE
         FROM products AS p
         LEFT JOIN view_agent AS a ON a.main_session_id = ? AND a.product_id = p.id AND a.creation_state = 'created'",
        product_predicate!(),
        " FOR SHARE OF p NOWAIT"
    ))
    .bind(&scope.session_id)
    .bind(&product.id)
    .bind(product.auth_version)
    .bind(product.key_version)
    .bind(product.expires_at)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    let archived = blocks(conn, &scope.session_id, &product.id).await?;
    let owned = if archived.is_empty() {
        hot_owned
    } else {
        archived
            .iter()
            .all(|block| block.owner.as_deref() == Some(product.id.as_str()))
    };
    if !owned {
        return Err(ArchiveError::SessionNotFound);
    }
    Ok(archived)
}

struct HotAgent {
    agent_id: String,
    owner: String,
    status: String,
    created: bool,
    run_id: Option<String>,
    folded_through: i64,
    is_main: bool,
    blocks: Option<String>,
}

async fn hot_agents(
    conn: &mut MySqlConnection,
    session: &str,
    product_id: &str,
) -> Result<Vec<HotAgent>, StoreError> {
    query(
        "SELECT agent_id COLLATE utf8mb4_0900_ai_ci, product_id COLLATE utf8mb4_0900_ai_ci,
                status COLLATE utf8mb4_0900_ai_ci, creation_state = 'created',
                run_id COLLATE utf8mb4_0900_ai_ci, folded_through, parent_agent_id IS NULL, blocks
         FROM view_agent WHERE session_id = ? AND product_id = ? ORDER BY view_agent.agent_id FOR UPDATE",
    )
    .bind(session)
    .bind(product_id)
    .try_map(|row: MySqlRow| {
        Ok(HotAgent {
            agent_id: row.try_get(0)?,
            owner: row.try_get(1)?,
            status: row.try_get(2)?,
            created: row.try_get(3)?,
            run_id: row.try_get(4)?,
            folded_through: row.try_get(5)?,
            is_main: row.try_get(6)?,
            blocks: row.try_get(7)?,
        })
    })
    .fetch_all(conn)
    .await
    .map_err(backend)
}

async fn owned_agents(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
) -> Result<Vec<HotAgent>, StoreError> {
    let agents = hot_agents(conn, &scope.session_id, &scope.product.id).await?;
    if agents.is_empty() || agents.iter().any(|agent| agent.owner != scope.product.id) {
        return Err(StoreError::InconsistentState);
    }
    Ok(agents)
}

async fn current_archive_blockers(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
    agents: &[HotAgent],
    has_active_lease: bool,
) -> Result<Option<ArchiveError>, StoreError> {
    let (queued_input_count, has_open_work): (i64, bool) = query_as(
        "SELECT (SELECT count(*) FROM inbox WHERE product_id = ? AND session_id = ?),
                EXISTS (SELECT 1 FROM delivery_outbox WHERE product_id = ? AND session_id = ?)
             OR EXISTS (SELECT 1 FROM background_process WHERE product_id = ? AND session_id = ?)",
    )
    .bind(&scope.product.id)
    .bind(&scope.session_id)
    .bind(&scope.product.id)
    .bind(&scope.session_id)
    .bind(&scope.product.id)
    .bind(&scope.session_id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    let queued_input_count = unsigned(queued_input_count)?;
    let mut pending_block_count = 0;
    let mut has_pending = false;
    for agent in agents {
        let Some(raw) = agent.blocks.as_deref() else { continue };
        let blocks: Vec<crate::store::blocking::projection::PendingBlock> =
            serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        has_pending |= !blocks.is_empty();
        pending_block_count += crate::store::observe::external_waits::external_keys(&blocks).len() as u64;
    }
    let blocked = has_active_lease || has_open_work || has_pending || queued_input_count != 0
        || agents.iter().any(|agent| agent.status != "idle" || !agent.created);
    Ok(blocked.then(|| ArchiveError::CurrentBlocked {
        activity: if agents.iter().any(|agent| agent.status == "running") { "running" } else { "idle" },
        pending_block_count,
        queued_input_count,
    }))
}

async fn interrupted_runs(
    conn: &mut MySqlConnection,
    session: &str,
    before: &[HotAgent],
) -> Result<Vec<ArchivedRun>, StoreError> {
    let mut stopped = Vec::new();
    for agent in before.iter().filter(|agent| agent.status == "running") {
        let run_id = agent.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
        let (content, digest, version): (String, String, i64) = query_as(
            "SELECT content, content_digest, format_version FROM journal
             WHERE session_id = ? AND agent_id = ? AND run_id = ?
               AND type = 'run.ended' AND seq > ? AND product_id = ? ORDER BY seq DESC LIMIT 1",
        )
        .bind(session)
        .bind(&agent.agent_id)
        .bind(run_id)
        .bind(agent.folded_through)
        .bind(&agent.owner)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::InconsistentState)?;
        let fields = checked_fields(&content, &digest, version)?;
        if fields.get("outcome").and_then(|raw| serde_json::from_str(raw.get()).ok())
            != Some("interrupted")
        {
            return Err(StoreError::InconsistentState);
        }
        stopped.push(ArchivedRun {
            agent_id: agent.agent_id.clone(),
            run_id: run_id.to_owned(),
        });
    }
    Ok(stopped)
}

async fn database_time(conn: &mut MySqlConnection) -> Result<f64, StoreError> {
    let now = db_time(conn).await?;
    if now.is_finite() && now >= 0.0 {
        Ok(now)
    } else {
        Err(StoreError::InconsistentState)
    }
}

async fn archive(
    conn: &mut MySqlConnection,
    request: &ArchiveRequest,
) -> Result<(ArchivedSession, bool), ArchiveError> {
    let session = &request.target.session_id;
    let product_id = &request.target.product.id;
    let archived = authorize(conn, &request.target).await?;
    if !archived.is_empty() && archived.iter().all(|block| !block.packed) {
        return Err(ArchiveError::SessionNotFound);
    }
    let request_id = request.target.request_id.as_deref().ok_or(StoreError::InconsistentState)?;
    if let Some(witness) = lifecycle_witness(
        conn, &request.target, &archived, "session.archived", request_id,
    ).await? {
        let retention_until = archive_replay_retention(&witness, request.close_active)?;
        let agents = lifecycle_agent_ids(conn, &request.target, &archived).await?;
        return Ok((ArchivedSession {
            agents,
            rows_packed: 0,
            retention_until,
            stopped: Vec::new(),
            abandoned_processes: Vec::new(),
        }, false));
    }
    if !archived.is_empty() {
        return Err(StoreError::InvalidIdentity.into());
    }
    // begin_locked already owns the main row. Fence each existing lease before
    // locking the remaining agent rows and sampling the database clock.
    let leases: Vec<(String, f64)> = query_as(
        "SELECT agent_id COLLATE utf8mb4_0900_ai_ci, expires_at FROM lease
         WHERE session_id = ? AND product_id = ? ORDER BY lease.agent_id FOR UPDATE",
    )
    .bind(session)
    .bind(product_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    let mut agents = owned_agents(conn, &request.target).await?;
    let stopped = if request.close_active {
        // Creation and Stop deliveries change the agent set and Run state.
        settle_delivery_for_archive(conn, product_id, session, &request.holder).await?;
        let settled_agents = owned_agents(conn, &request.target).await?;
        for agent in settled_agents.iter().filter(|agent| agent.status == "running") {
            let target = Target {
                session_id: session,
                agent_id: &agent.agent_id,
            };
            // Archiving closes an active Run with no user partial: the batch
            // writes no new model-output text (an ended tool merges its result
            // into a card whose call triple was masked when it was proposed).
            close_current_run(
                conn, target, &request.target.product.id, &request.holder, &Default::default(),
            ).await?;
        }
        let stopped = interrupted_runs(conn, session, &agents).await?;
        agents = settled_agents;
        stopped
    } else {
        let now = comparison_time(conn).await?;
        let has_active_lease = leases.iter().any(|(_, expires)| *expires > now);
        if let Some(blocked) = current_archive_blockers(conn, &request.target, &agents, has_active_lease).await? {
            return Err(blocked);
        }
        Vec::new()
    };
    // Release idle lease claims as well as any expired lease rows.
    query("DELETE FROM lease WHERE session_id = ? AND product_id = ?")
        .bind(session)
        .bind(product_id)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
    let abandoned_processes = if request.close_active {
        settle_delivery_for_archive(conn, product_id, session, &request.holder).await?;
        let removed = abandon_session_processes(conn, product_id, session).await?;
        let unsettled: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = ? AND product_id = ?)
                 OR EXISTS (SELECT 1 FROM background_process WHERE session_id = ? AND product_id = ?)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE session_id = ? AND product_id = ?
                            AND (creation_state <> 'created' OR status <> 'idle'))",
        )
        .bind(session).bind(product_id)
        .bind(session).bind(product_id)
        .bind(session).bind(product_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(backend)?;
        if unsettled {
            return Err(StoreError::InconsistentState.into());
        }
        removed
    } else {
        Vec::new()
    };
    let now = database_time(conn).await?;
    let deadline = now + request.retention_seconds;
    if !deadline.is_finite() {
        return Err(ArchiveError::InvalidRetention);
    }
    let mut rows_packed = 0_usize;
    for agent in &agents {
        let target = Target {
            session_id: session,
            agent_id: &agent.agent_id,
        };
        let packed = pack_agent(
            conn,
            target,
            &agent.owner,
            now,
            deadline,
            request.close_active,
            request.target.request_id.as_deref().filter(|_| agent.is_main),
        )
        .await?;
        rows_packed = rows_packed
            .checked_add(packed)
            .ok_or(StoreError::InconsistentState)?;
    }
    // The inbox foreign keys remove receipts before agent rows are deleted.
    for (sql, expected) in [
        ("DELETE FROM inbox WHERE session_id = ? AND product_id = ?", None),
        ("DELETE FROM compaction_receipt WHERE session_id = ? AND product_id = ?", None),
        ("DELETE FROM journal WHERE session_id = ? AND product_id = ?", Some(rows_packed)),
        ("DELETE FROM hook_boundary_position WHERE session_id = ? AND product_id = ?", None),
        ("DELETE FROM run_identity WHERE session_id = ? AND product_id = ?", None),
        ("DELETE FROM view_context WHERE session_id = ? AND product_id = ?", None),
        ("DELETE FROM view_timeline WHERE session_id = ? AND product_id = ?", None),
        ("DELETE FROM view_agent WHERE session_id = ? AND product_id = ?", Some(agents.len())),
    ] {
        let deleted = query(sql)
            .bind(session)
            .bind(product_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        if expected.is_some_and(|count| usize::try_from(deleted.rows_affected()).ok() != Some(count)) {
            return Err(StoreError::InconsistentState.into());
        }
    }
    query("DELETE FROM view_tool_state WHERE product_id = ? AND session_id = ?")
        .bind(&request.target.product.id)
        .bind(session)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
    Ok((ArchivedSession {
        agents: agents.into_iter().map(|agent| agent.agent_id).collect(),
        rows_packed,
        retention_until: Some(deadline),
        stopped,
        abandoned_processes,
    }, true))
}

const ARCHIVE_FACT_COLUMNS: &str = "SELECT session_id COLLATE utf8mb4_0900_ai_ci AS session_id,
                agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, seq,
                type COLLATE utf8mb4_0900_ai_ci AS kind, run_id COLLATE utf8mb4_0900_ai_ci AS run_id,
                step, source_key COLLATE utf8mb4_0900_ai_ci AS source_key, occurred_at,
                format_version, content, content_digest, call_id COLLATE utf8mb4_0900_ai_ci AS call_id,
                commit_first_seq, commit_revision, imported,
                CONVERT(delivery_digest USING utf8mb4) COLLATE utf8mb4_0900_ai_ci AS delivery_digest";

async fn pack_agent(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    owner: &str,
    now: f64,
    deadline: f64,
    quiet: bool,
    request_id: Option<&str>,
) -> Result<usize, StoreError> {
    let (head, revision, last_input_at, is_main): (i64, i64, Option<f64>, bool) = query_as(
        "SELECT folded_through, rev, last_input_at, parent_agent_id IS NULL FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?
         AND creation_state = 'created' AND status = 'idle' AND open_model_seq IS NULL",
    ).bind(owner).bind(target.session_id).bind(target.agent_id).fetch_optional(&mut *conn).await
        .map_err(backend)?.ok_or(StoreError::InconsistentState)?;
    let preceding = unsigned(head)?;
    let head = super::commit::read_session_head(conn, owner, target.session_id).await?;
    let reserved = super::commit::reserve_session_head(conn, owner, target.session_id, head, preceding, 1).await?;
    let seq = sql_sequence(reserved + 1)?;
    let marker = ArchiveFact::archive(
        target.session_id, target.agent_id, seq, now, deadline, request_id, quiet,
    );
    insert_fact(conn, owner, &marker).await?;
    let rows = query(&format!(
        "{ARCHIVE_FACT_COLUMNS} FROM journal
         WHERE session_id = ? AND agent_id = ? AND product_id = ? ORDER BY seq",
    )).bind(target.session_id).bind(target.agent_id).bind(owner)
        .try_map(super::rewind_fork::decode_fact).fetch_all(&mut *conn).await.map_err(backend)?;
    let historical_rows = query(&format!(
        "{ARCHIVE_FACT_COLUMNS} FROM journal j
         WHERE j.session_id = ? AND j.product_id = ? AND j.imported
           AND EXISTS (SELECT 1 FROM view_agent main WHERE main.session_id = j.session_id
             AND main.product_id = j.product_id AND main.agent_id = ? AND main.parent_agent_id IS NULL)
           AND NOT EXISTS (SELECT 1 FROM view_agent a WHERE a.product_id = j.product_id
             AND a.session_id = j.session_id AND a.agent_id = j.agent_id)
         ORDER BY j.seq",
    )).bind(target.session_id).bind(owner).bind(target.agent_id)
        .try_map(super::rewind_fork::decode_fact).fetch_all(&mut *conn).await.map_err(backend)?;
    let inbox = query(
        "SELECT i.session_id COLLATE utf8mb4_0900_ai_ci AS session_id,
                i.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, i.arrival,
                i.source_key COLLATE utf8mb4_0900_ai_ci AS source_key, i.kind COLLATE utf8mb4_0900_ai_ci AS kind,
                i.title, i.body, i.wake, i.config, i.request_id COLLATE utf8mb4_0900_ai_ci AS request_id,
                i.source_principal, i.metadata, r.received_at, i.attachments,
                i.compaction_intent, i.into_model_input, i.origin, i.requested_wake, i.input_format
         FROM inbox AS i LEFT JOIN inbox_receipt AS r ON r.arrival = i.arrival
         WHERE i.session_id = ? AND i.agent_id = ? AND i.product_id = ? ORDER BY i.arrival FOR UPDATE OF i",
    ).bind(target.session_id).bind(target.agent_id).bind(owner).try_map(|row: MySqlRow| {
        let wake: bool = row.try_get("wake")?;
        let requested_wake: Option<bool> = row.try_get("requested_wake")?;
        let input_format: i64 = row.try_get("input_format")?;
        Ok(ArchiveInbox {
            session_id: row.try_get("session_id")?, agent_id: row.try_get("agent_id")?, arrival: row.try_get("arrival")?,
            source_key: row.try_get("source_key")?, kind: row.try_get("kind")?, title: row.try_get("title")?,
            body: row.try_get("body")?, wake: wake && !quiet,
            config: row.try_get("config")?, request_id: row.try_get("request_id")?,
            source_principal: row.try_get("source_principal")?, metadata: row.try_get("metadata")?,
            received_at: row.try_get("received_at")?, attachments: row.try_get("attachments")?,
            compaction_intent: row.try_get("compaction_intent")?, into_model_input: row.try_get("into_model_input")?,
            origin: row.try_get("origin")?,
            requested_wake: requested_wake.or((quiet && wake).then_some(wake)),
            // Only a next-generation row carries its generation in the bundle;
            // a legacy row stays `None` so bundles remain byte-compatible.
            input_format: (input_format != crate::store::admission::INTERNAL_INPUT_FORMAT)
                .then_some(input_format),
        })
    }).fetch_all(&mut *conn).await.map_err(backend)?;
    let payload = ArchivePayload { rows, inbox, last_input_at, historical_rows };
    payload.validate(target.session_id, target.agent_id, deadline)?;
    // The creation locator travels with the main row into its block, so a
    // creation retry still finds an archived session that exists. The query
    // itself keeps it to the main row; subagent blocks and legacy rows carry none.
    let (creation_request_id, creation_content_digest): (Option<String>, Option<Vec<u8>>) = query_as(
        "SELECT creation_request_id COLLATE utf8mb4_0900_ai_ci, creation_content_digest FROM view_agent
         WHERE session_id = ? AND agent_id = ? AND product_id = ? AND parent_agent_id IS NULL",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .unwrap_or_default();
    let fork_request_id: Option<String> = query_scalar(
        "SELECT JSON_UNQUOTE(JSON_EXTRACT(content, '$.request_id')) COLLATE utf8mb4_0900_ai_ci
         FROM journal WHERE session_id = ? AND agent_id = ? AND product_id = ?
           AND type = 'session.forked' AND NOT imported",
    ).bind(target.session_id).bind(target.agent_id).bind(owner)
        .fetch_optional(&mut *conn).await.map_err(backend)?;
    let inserted = query(
        "INSERT INTO archive_block (session_id, agent_id, product_id, creation_request_id,
                                    fork_request_id, payload, retention_until, packed_at, rev, creation_content_digest, is_main)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    ).bind(target.session_id).bind(target.agent_id).bind(owner).bind(creation_request_id)
        .bind(fork_request_id)
        .bind(payload.encode()?)
        .bind(deadline).bind(now).bind(revision).bind(creation_content_digest).bind(is_main).execute(conn).await.map_err(backend)?;
    expect_one(inserted.rows_affected())?;
    Ok(payload.rows.len() + payload.historical_rows.len())
}

pub(super) async fn insert_fact(conn: &mut MySqlConnection, product_id: &str, fact: &ArchiveFact) -> Result<(), StoreError> {
    insert_fact_batch(conn, product_id, std::slice::from_ref(fact)).await
}

async fn insert_fact_batch(
    conn: &mut MySqlConnection,
    product_id: &str,
    facts: &[ArchiveFact],
) -> Result<(), StoreError> {
    let runs = facts.iter().filter(|fact| fact.kind == "run.started").map(|fact| {
        let run_id = fact.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
        Ok((fact.session_id.as_str(), run_id))
    }).collect::<Result<Vec<_>, StoreError>>()?;
    if !runs.is_empty() {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO run_identity (product_id, session_id, run_id) ",
        );
        statement.push_values(&runs, |mut row, (session, run)| {
            row.push_bind(product_id).push_bind(*session).push_bind(*run);
        });
        let inserted = statement.build().execute(&mut *conn).await
            .map_err(super::internal_inbox::identity_insert_error)?;
        if inserted.rows_affected() != runs.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }

    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
            format_version, content, content_digest, call_id, commit_first_seq, commit_revision, delivery_digest, imported, product_id) ",
    );
    statement.push_values(facts, |mut row, fact| {
        row.push_bind(fact.session_id.as_str())
            .push_bind(fact.agent_id.as_str())
            .push_bind(fact.seq)
            .push_bind(fact.kind.as_str())
            .push_bind(fact.run_id.as_deref())
            .push_bind(fact.step)
            .push_bind(fact.source_key.as_deref())
            .push_bind(fact.occurred_at)
            .push_bind(fact.format_version)
            .push_bind(fact.content.as_str())
            .push_bind(fact.content_digest.as_str())
            .push_bind(fact.call_id.as_deref())
            .push_bind(fact.commit_first_seq)
            .push_bind(fact.commit_revision)
            .push_bind(fact.delivery_digest.as_deref())
            .push_bind(fact.imported)
            .push_bind(product_id);
    });
    let inserted = statement.build().execute(conn).await.map_err(backend)?;
    if inserted.rows_affected() != facts.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn unarchive(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
    masks: &crate::store::step_mask::MaskState,
) -> Result<(Vec<String>, bool), ArchiveError> {
    let session = &scope.session_id;
    let archived = authorize(conn, scope).await?;
    if let Some(request_id) = scope.request_id.as_deref()
        && lifecycle_witness(conn, scope, &archived, "session.restored", request_id)
            .await?.is_some()
    {
        return Ok((lifecycle_agent_ids(conn, scope, &archived).await?, false));
    }
    if archived.is_empty() || archived.iter().any(|block| !block.packed) {
        return Err(ArchiveError::SessionNotFound);
    }
    let now = database_time(conn).await?;
    let packet = query_scalar("SELECT CAST(@@SESSION.max_allowed_packet AS SIGNED)")
        .fetch_one(&mut *conn).await.map_err(backend)?;
    let limits = WriteLimits::for_packet(packet)?;
    let mut bundles = Vec::with_capacity(archived.len());
    let mut head = 0;
    for block in archived {
        let payload = read_packed(conn, scope, &block).await?;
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
        // CF-30: the fold replays the configuration in journal order and
        // freezes one mask per step; every rebuilt card takes its own step's.
        let factory = masks.factory();
        let plan = ArchiveProjection::fold_with_masks(&scope.product.id, &payload.rows, factory.as_ref())?;
        // A restore rewrites this session's history: nothing cached for it
        // from before is trusted.
        masks.forget_session(&scope.session_id);
        for facts in [&payload.rows, &payload.historical_rows] {
            for chunk in limits.chunks(facts, |fact| {
                scope.product.id.len() + fact.session_id.len() + fact.agent_id.len()
                    + fact.kind.len() + fact.content.len() + fact.content_digest.len()
                    + fact.run_id.as_deref().map_or(0, str::len)
                    + fact.source_key.as_deref().map_or(0, str::len)
                    + fact.call_id.as_deref().map_or(0, str::len)
                    + fact.delivery_digest.as_deref().map_or(0, str::len)
                    + 160
            }) {
                insert_fact_batch(conn, &scope.product.id, chunk).await?;
            }
        }
        super::commit::run_source::restore(conn, &scope.product.id, target, &payload.rows).await?;
        super::compaction::project_imported_archives(conn, &scope.product.id, &payload.historical_rows, revision).await?;
        restore_receipts(conn, target, &scope.product.id, &payload.rows).await?;
        insert_fact(conn, &scope.product.id, &marker).await?;
        rebuild(
            conn,
            target,
            &scope.product.id,
            plan,
            marker.seq,
            revision,
            block.creation_request_id.as_deref(),
            block.creation_content_digest.as_deref(),
            payload.last_input_at,
            limits,
        )
        .await?;
        rebuild_process_directory(conn, target, &scope.product.id, &payload, marker.seq).await?;
        for fact in payload.rows.iter().filter(|fact| {
            !fact.imported && fact.kind == "input.received" && fact.run_id.is_some()
        }) {
            let content: Value = serde_json::from_str(&fact.content)
                .map_err(|_| StoreError::InconsistentState)?;
            if content["compaction_intent"] == true || content["input"]["kind"] == "compact" {
                record_compaction_input(
                    conn,
                    target,
                    &scope.product.id,
                    fact.run_id.as_deref().ok_or(StoreError::InconsistentState)?,
                    unsigned(fact.seq)?,
                    &fact.content,
                    fact.format_version,
                )
                .await?;
            }
        }
        for item in &payload.inbox {
            restore_inbox(conn, &scope.product.id, item).await?;
        }
        agents.push(block.agent_id);
    }
    let updated = query(
        "UPDATE view_agent SET journal_head = ?, process_directory_rev = ?, process_directory_generation = ?
         WHERE product_id = ? AND main_session_id = ? AND parent_agent_id IS NULL AND folded_through <= ?",
    )
    .bind(head)
    .bind(head)
    .bind(head)
    .bind(&scope.product.id)
    .bind(session)
    .bind(head)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState.into());
    }
    let deleted = query("DELETE FROM archive_block WHERE session_id = ? AND product_id = ?")
        .bind(session)
        .bind(&scope.product.id)
        .execute(conn)
        .await
        .map_err(backend)?;
    if usize::try_from(deleted.rows_affected()).ok() != Some(agents.len()) {
        return Err(StoreError::InconsistentState.into());
    }
    Ok((agents, true))
}

async fn rebuild_process_directory(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    owner: &str,
    payload: &ArchivePayload,
    revision: i64,
) -> Result<(), StoreError> {
    for fact in process_directory_facts(payload, owner, target.session_id)? {
        match fact {
            ProcessDirectoryFact::Start(start) => {
                let identity = &start.identity;
                query(
                    "INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id,
                        device_id, call_id, stable_device_id, runtime_instance_id, workspace_id,
                        note, command, cwd, log_path, start_seq, registered_at, registered, started_at, rev)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE, ?, ?)",
                )
                .bind(owner)
                .bind(target.session_id)
                .bind(target.agent_id)
                .bind(&identity.key.process_id)
                .bind(&identity.device_id)
                .bind(&identity.call_id)
                .bind(identity.stable_device_id.as_deref())
                .bind(identity.runtime_instance_id.as_deref())
                .bind(start.workspace_id.as_deref())
                .bind(&start.note)
                .bind(&start.command)
                .bind(&start.cwd)
                .bind(start.log_path.as_deref())
                .bind(start.seq)
                .bind(start.occurred_at)
                .bind(start.started_at)
                .bind(revision)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
            }
            ProcessDirectoryFact::Settlement(notice) => {
                query(
                    "UPDATE view_process_directory
                     SET outcome = ?, started_at = COALESCE(?, started_at), finished_at = ?, duration_ms = ?
                     WHERE product_id = ? AND session_id = ? AND agent_id = ?
                       AND process_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                       AND call_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                       AND device_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                       AND process_id = ? AND call_id = ? AND device_id = ?",
                )
                .bind(notice.outcome.as_str())
                .bind(notice.started_at)
                .bind(notice.finished_at)
                .bind(notice.duration_ms)
                .bind(owner)
                .bind(target.session_id)
                .bind(target.agent_id)
                .bind(&notice.process_id)
                .bind(&notice.call_id)
                .bind(&notice.device_id)
                .bind(&notice.process_id)
                .bind(&notice.call_id)
                .bind(&notice.device_id)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
            }
        }
    }
    Ok(())
}

async fn rebuild(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    owner: &str,
    plan: ArchiveProjection<'_>,
    head: i64,
    revision: i64,
    creation_request_id: Option<&str>,
    creation_content_digest: Option<&[u8]>,
    last_input_at: Option<f64>,
    limits: WriteLimits,
) -> Result<(), StoreError> {
    let agent = plan.agent;
    let dispatch_run = agent.encode_dispatch_run();
    let config = agent.config.as_ref().map(crate::store::journal::canonical_object);
    let inherited_subagents = agent.encode_inherited_subagents()?;
    let config_sources = agent.encode_config_sources();
    // The restored main row owns the session's allocation watermark; a restored
    // subject row carries none (the CHECK forbids it). Decide before `parent_agent_id`
    // is moved into the statement.
    let session_head = agent.parent_agent_id.is_none().then_some(head);
    let inserted = query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state, status,
             metadata, folded_through, journal_head, rev, timeline_reset_rev, agent_rev, inbox_rev, run_id, step,
             last_step_end_seq, last_title, started_at, finished_at, last_outcome, last_reason,
             last_completed, config, config_seq, config_request_id, config_occurred_at, source_principal,
             parent_call_id, definition_name, task_title, processes_rev, tool_sources, inherited_subagents,
             config_sources, creation_request_id, subagent_result, answer_seq, last_input_at,
             rewind_seq, creation_content_digest, dispatch_run, first_round_started_at, first_round_finished_at,
             agent_name, model_metrics, compaction_archives)
         VALUES (?, ?, ?, ?, 'created', 'idle',
                 ?, ?, ?, ?, ?, ?, ?, ?, ?,
                 ?, ?, ?, ?, ?, ?, ?, ?,
                 ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    ).bind(target.session_id).bind(target.agent_id).bind(owner).bind(agent.parent_agent_id)
        .bind(agent.metadata).bind(head).bind(session_head)
        .bind(revision).bind(revision).bind(revision).bind(revision)
        .bind(agent.run_id).bind(agent.step).bind(agent.last_step_end).bind(agent.title)
        .bind(agent.started).bind(agent.finished).bind(agent.outcome).bind(agent.reason).bind(agent.completed)
        .bind(config).bind(agent.config_seq).bind(agent.config_request_id).bind(agent.config_at).bind(agent.source)
        .bind(agent.parent_call_id).bind(agent.definition_name).bind(agent.task_title).bind(revision)
        .bind(agent.tool_sources.encode()?)
        .bind(inherited_subagents)
        .bind(config_sources)
        // Only a next-generation main row carries a locator; a legacy or subagent
        // block restores without one, exactly as it was packed.
        .bind(creation_request_id)
        .bind(agent.subagent_result)
        .bind(agent.answer_seq)
        .bind(last_input_at)
        .bind(agent.rewind_seq)
        .bind(creation_content_digest)
        .bind(dispatch_run)
        .bind(agent.first_round_started_at)
        .bind(agent.first_round_finished_at)
        // BL-30: the agent name comes back from `session.created`, NULL on an older row.
        .bind(agent.agent_name).bind(agent.model_metrics).bind(agent.compaction_archives.encode()?)
        .execute(&mut *conn).await.map_err(backend)?;
    expect_one(inserted.rows_affected())?;
    super::tool_state::install(conn, owner, target.session_id, target.agent_id, &plan.tool_state, false).await?;
    for chunk in limits.chunks(&plan.context, |entry| {
        owner.len() + target.session_id.len() + target.agent_id.len()
            + entry.key.len() + entry.message.as_deref().map_or(0, str::len)
            + 96
    }) {
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO view_context
                (session_id, agent_id, seq, idx, entry_key, last_seq, state, message, product_id) ",
        );
        statement.push_values(chunk, |mut row, entry| {
            row.push_bind(target.session_id)
                .push_bind(target.agent_id)
                .push_bind(entry.seq)
                .push_bind(entry.idx)
                .push_bind(entry.key.as_str())
                .push_bind(entry.last_seq)
                .push_bind(entry.state())
                .push_bind(entry.message.as_deref())
                .push_bind(owner);
        });
        let inserted = statement.build().execute(&mut *conn).await.map_err(backend)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    let revision = unsigned(revision)?;
    for (fact, mask) in plan.visible_facts.iter().zip(&plan.fact_masks) {
        if let Some(result) = crate::store::observe::input_result::rebuild(fact)? {
            super::input_result::record(conn, owner, target.session_id, target.agent_id, fact.seq, result).await?;
        }
        project_timeline_fact(
            conn,
            owner,
            TimelineFact {
                session_id: target.session_id,
                agent_id: target.agent_id,
                seq: unsigned(fact.seq)?,
                rev: revision,
                run_id: fact.run_id.as_deref(),
                step: fact.step.map(unsigned).transpose()?,
                kind: &fact.kind,
                content: &fact.timeline_content(&plan.legacy_run_usage)?,
                occurred_at: fact.occurred_at,
            },
            mask.as_ref(),
        )
        .await?;
    }
    Ok(())
}

async fn restore_inbox(conn: &mut MySqlConnection, product_id: &str, item: &ArchiveInbox) -> Result<(), StoreError> {
    let inserted = query(
        "INSERT INTO inbox (arrival, session_id, agent_id, source_key, kind, title, body, wake,
                             config, request_id, source_principal, metadata, attachments,
                             compaction_intent, into_model_input, origin, requested_wake, input_format, product_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    ).bind(item.arrival).bind(&item.session_id).bind(&item.agent_id).bind(&item.source_key).bind(&item.kind)
        .bind(&item.title).bind(&item.body).bind(item.wake).bind(&item.config).bind(&item.request_id)
        .bind(&item.source_principal).bind(item.metadata.as_deref()).bind(item.attachments.as_deref())
        .bind(item.compaction_intent).bind(item.into_model_input).bind(item.origin.as_deref()).bind(item.requested_wake)
        // An absent generation in the bundle is the legacy contract, like the column default.
        .bind(item.input_format.unwrap_or(crate::store::admission::INTERNAL_INPUT_FORMAT))
        .bind(product_id)
        .execute(&mut *conn).await.map_err(backend)?;
    expect_one(inserted.rows_affected())?;
    if let Some(received_at) = item.received_at {
        let inserted = query("INSERT INTO inbox_receipt (arrival, received_at) VALUES (?, ?)")
            .bind(item.arrival)
            .bind(received_at)
            .execute(conn)
            .await
            .map_err(backend)?;
        expect_one(inserted.rows_affected())?;
    }
    Ok(())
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

async fn read_packed(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
    block: &Block,
) -> Result<ArchivePayload, StoreError> {
    let raw: Vec<u8> = query_scalar(
        "SELECT payload FROM archive_block WHERE session_id = ? AND agent_id = ? AND product_id = ?",
    )
    .bind(&scope.session_id)
    .bind(&block.agent_id)
    .bind(&scope.product.id)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    let deadline = block.deadline.filter(|until| until.is_finite()).ok_or(StoreError::InconsistentState)?;
    let payload = ArchivePayload::decode(&raw)?;
    payload.validate(&scope.session_id, &block.agent_id, deadline)?;
    Ok(payload)
}

async fn lifecycle_agent_ids(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
    blocks: &[Block],
) -> Result<Vec<String>, StoreError> {
    if !blocks.is_empty() {
        return Ok(blocks.iter().map(|block| block.agent_id.clone()).collect());
    }
    query_scalar(
        "SELECT agent_id COLLATE utf8mb4_0900_ai_ci FROM view_agent WHERE product_id = ? AND session_id = ? ORDER BY view_agent.agent_id",
    )
    .bind(&scope.product.id)
    .bind(&scope.session_id)
    .fetch_all(conn)
    .await
    .map_err(backend)
}

async fn lifecycle_witness(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
    blocks: &[Block],
    kind: &str,
    request_id: &str,
) -> Result<Option<Value>, StoreError> {
    if blocks.is_empty() {
        let fact: Option<(String, String, i64)> = query_as(
            "SELECT content, content_digest, format_version FROM journal
             WHERE product_id = ? AND session_id = ? AND type = ? AND NOT imported
               AND CAST(JSON_UNQUOTE(JSON_EXTRACT(content, '$.request_id')) AS BINARY) = CAST(? AS BINARY)",
        )
        .bind(&scope.product.id)
        .bind(&scope.session_id)
        .bind(kind)
        .bind(request_id)
        .fetch_optional(conn)
        .await
        .map_err(backend)?;
        return fact.map(|(content, digest, format)| {
            checked_fields(&content, &digest, format)?;
            serde_json::from_str(&content).map_err(|_| StoreError::InconsistentState)
        }).transpose();
    }
    for block in blocks.iter().filter(|block| block.packed) {
        let payload = read_packed(conn, scope, block).await?;
        for fact in payload.rows.iter().filter(|fact| !fact.imported && fact.kind == kind) {
            let content = crate::store::rewind_fork::verified_content(fact)?;
            if content["request_id"].as_str() == Some(request_id) {
                return Ok(Some(content));
            }
        }
    }
    Ok(None)
}

async fn delete(
    conn: &mut MySqlConnection,
    scope: &ArchiveScope,
    allowed: bool,
) -> Result<(Vec<String>, bool), ArchiveError> {
    let archived = authorize(conn, scope).await?;
    if !archived.is_empty() && archived.iter().all(|block| !block.packed) {
        return Err(ArchiveError::SessionNotFound);
    }
    if !allowed {
        return Err(ArchiveError::DeleteDisabled);
    }
    if archived.is_empty() {
        return Err(ArchiveError::SessionNotArchived);
    }
    let cleared = clear_payloads(conn, &scope.session_id, &scope.product.id, &archived, false).await?;
    Ok((archived.into_iter().map(|block| block.agent_id).collect(), cleared != 0))
}

async fn clear_payloads(
    conn: &mut MySqlConnection,
    session: &str,
    product_id: &str,
    archived: &[Block],
    expired_only: bool,
) -> Result<usize, StoreError> {
    let mut cleared = 0;
    for block in archived {
        if !block.packed && block.deadline.is_none() {
            continue;
        }
        let deadline = block
            .deadline
            .filter(|deadline| deadline.is_finite())
            .ok_or(StoreError::InconsistentState)?;
        let changed = query(concat!(
            "UPDATE archive_block SET payload = NULL, retention_until = NULL, creation_content_digest = NULL
             WHERE session_id = ? AND agent_id = ? AND product_id = ? AND payload IS NOT NULL AND retention_until = ?
               AND (NOT ? OR retention_until <= ",
            comparison_now!(),
            ")"
        ))
        .bind(session)
        .bind(&block.agent_id)
        .bind(product_id)
        .bind(deadline)
        .bind(expired_only)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
        expect_one(changed.rows_affected())?;
        cleared += 1;
    }
    Ok(cleared)
}

async fn expiry_candidates(
    conn: &mut MySqlConnection,
    after: Option<&ArchiveExpiryCursor>,
) -> Result<Vec<ArchiveExpiryCursor>, StoreError> {
    type CursorRow = (f64, String, String, String);
    const LIMIT: u32 = ARCHIVE_EXPIRY_PAGE as u32;
    const COLUMNS: &str = "SELECT retention_until, session_id COLLATE utf8mb4_0900_ai_ci,
                agent_id COLLATE utf8mb4_0900_ai_ci, product_id COLLATE utf8mb4_0900_ai_ci
         FROM archive_block FORCE INDEX (archive_block_expiry)
         WHERE payload IS NOT NULL AND retention_until <= ";
    const ORDER: &str =
        "ORDER BY retention_until, archive_block.session_id, archive_block.agent_id, archive_block.product_id LIMIT ?";
    let rows = if let Some(after) = after {
        // Explicit lexicographic bounds let MySQL range-scan the composite index.
        let sql = format!(
            "{COLUMNS}{} AND (retention_until > ?
             OR (retention_until = ? AND session_id > ?)
             OR (retention_until = ? AND session_id = ? AND agent_id > ?)
             OR (retention_until = ? AND session_id = ? AND agent_id = ? AND product_id > ?)) {ORDER}",
            comparison_now!()
        );
        query_as::<_, CursorRow>(&sql)
            .bind(after.retention_until)
            .bind(after.retention_until)
            .bind(&after.session_id)
            .bind(after.retention_until)
            .bind(&after.session_id)
            .bind(&after.agent_id)
            .bind(after.retention_until)
            .bind(&after.session_id)
            .bind(&after.agent_id)
            .bind(after.product_id.as_deref().ok_or(StoreError::InvalidIdentity)?)
            .bind(LIMIT)
            .fetch_all(conn)
            .await
            .map_err(backend)?
    } else {
        let sql = format!("{COLUMNS}{} {ORDER}", comparison_now!());
        query_as::<_, CursorRow>(&sql)
            .bind(LIMIT)
            .fetch_all(conn)
            .await
            .map_err(backend)?
    };
    Ok(rows
        .into_iter()
        .map(
            |(retention_until, session_id, agent_id, product_id)| ArchiveExpiryCursor {
                retention_until,
                session_id,
                agent_id,
                product_id: Some(product_id),
            },
        )
        .collect())
}

fn expect_one(affected: u64) -> Result<(), StoreError> {
    if affected == 1 {
        Ok(())
    } else {
        Err(StoreError::InconsistentState)
    }
}


async fn comparison_time(connection: &mut MySqlConnection) -> Result<f64, StoreError> {
    query_scalar(concat!("SELECT ", comparison_now!()))
        .fetch_one(connection)
        .await
        .map_err(backend)
}
