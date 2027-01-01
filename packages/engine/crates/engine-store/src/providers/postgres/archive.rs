//! PostgreSQL whole-session archive and restore transactions.

use std::collections::HashSet;

use serde_json::Value;
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgConnection, PgRow};

use crate::store::{
    ArchiveError, ArchiveExpiryCursor, ArchivePurge,
    ArchiveSession, ArchiveStore, ArchiveTarget, ArchivedRun, ArchivedSession, StoreError,
    archive::{
        ARCHIVE_EXPIRY_PAGE, ArchiveFact, ArchiveInbox, ArchivePayload, ArchiveRequest,
        ArchiveScope, archive_replay_retention,
        restore::{ArchiveProjection, ProcessDirectoryFact, process_directory_facts},
    },
    journal::checked_fields,
    rewind_fork::verified_content,
};

use super::{
    PostgresProvider,
    admission::{product_query, with_product},
    background_process::abandon_session_processes,
    commit::replay,
    compaction::{record_compaction_input, restore_receipts},
    database::query_error,
    delivery::settle_delivery_for_archive,
    observe::{TimelineFact, project_timeline_fact},
    run::{Target, optional_unsigned, unsigned},
    stop::close_current_run,
};

// Only read-only rejections go in the inner result. Every failure after the
// first write must reach the transaction as a rollback, including a failed stop.
type Outcome<T> = Result<Result<T, ArchiveError>, StoreError>;

impl ArchiveStore for PostgresProvider {
    async fn archive_current(
        &self,
        request: ArchiveSession<'_>,
        request_id: &str,
    ) -> Result<ArchivedSession, ArchiveError> {
        let mut request = ArchiveRequest::try_from(request)?;
        request.target = request.target.with_request_id(request_id)?;
        let session = request.target.session_id.clone();
        self.write(Some(&session), move |connection| Box::pin(archive(connection, request))).await?
    }

    async fn restore_current(
        &self,
        target: ArchiveTarget<'_>,
        request_id: &str,
    ) -> Result<Vec<String>, ArchiveError> {
        let scope = ArchiveScope::try_from(target)?.with_request_id(request_id)?;
        let session = scope.session_id.clone();
        let masks = self.masks.clone();
        self.write(Some(&session), move |connection| {
            // The mask state lives inside the returned operation: it is shared
            // (an `Arc`), and the operation must own what it borrows.
            let masks = masks.clone();
            Box::pin(async move { unarchive(connection, scope, &masks).await })
        })
            .await?
    }

    async fn delete_current(
        &self,
        target: ArchiveTarget<'_>,
        allow_delete: bool,
    ) -> Result<Vec<String>, ArchiveError> {
        let scope = ArchiveScope::try_from(target)?;
        let session = scope.session_id.clone();
        self.write(Some(&session), move |connection| Box::pin(delete(connection, scope, allow_delete)))
            .await?
    }

    async fn purge_expired_archives(
        &self,
        after: Option<&ArchiveExpiryCursor>,
    ) -> Result<ArchivePurge, StoreError> {
        let after = after.cloned();
        let candidates = self
            .read(move |connection| Box::pin(expiry_page(connection, after)))
            .await?;
        let mut report = ArchivePurge {
            next_cursor: (candidates.len() == ARCHIVE_EXPIRY_PAGE)
                .then(|| candidates[ARCHIVE_EXPIRY_PAGE - 1].clone()),
            ..ArchivePurge::default()
        };
        let mut visited = HashSet::new();
        for candidate in &candidates {
            let session = &candidate.session_id;
            let product = candidate.product_id.as_deref().ok_or(StoreError::InconsistentState)?;
            if !visited.insert((product, session)) {
                continue;
            }
            let locked_session = session.clone();
            let product = product.to_owned();
            match self
                .write(Some(session), move |connection| {
                    Box::pin(async move { purge_session(connection, &locked_session, &product).await })
                })
                .await
            {
                Ok(count) => report.blocks_cleared += count,
                Err(_) => report.failed_sessions += 1,
            }
        }
        Ok(report)
    }
}

struct Block {
    agent_id: String,
    owner: Option<String>,
    deadline: Option<f64>,
    packed: bool,
    revision: i64,
}

async fn lock_blocks(
    connection: &mut PgConnection,
    session: &str,
    product: &str,
) -> Result<Vec<Block>, StoreError> {
    query(
        "SELECT agent_id, product_id, retention_until, payload IS NOT NULL, rev
         FROM archive_block WHERE session_id = $1 AND product_id = $2 ORDER BY agent_id FOR UPDATE",
    )
    .bind(session)
    .bind(product)
    .try_map(|row: PgRow| {
        Ok(Block {
            agent_id: row.try_get(0)?,
            owner: row.try_get(1)?,
            deadline: row.try_get(2)?,
            packed: row.try_get(3)?,
            revision: row.try_get(4)?,
        })
    })
    .fetch_all(connection)
    .await
    .map_err(query_error)
}

const AUTHORIZE: &str = with_product!(
    " SELECT auth.allowed, (SELECT product_id FROM view_agent
         WHERE session_id = $5 AND product_id = $1 AND parent_agent_id IS NULL AND creation_state = 'created')
      FROM auth"
);

async fn authorized_blocks(
    connection: &mut PgConnection,
    scope: &ArchiveScope,
) -> Result<Option<Vec<Block>>, StoreError> {
    let (allowed, hot_owner): (bool, Option<String>) = product_query(AUTHORIZE, &scope.product)
        .bind(&scope.session_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(query_error)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    let blocks = lock_blocks(connection, &scope.session_id, &scope.product.id).await?;
    let owner = Some(scope.product.id.as_str());
    let owned = if blocks.is_empty() {
        hot_owner.as_deref() == owner
    } else {
        blocks.iter().all(|block| block.owner.as_deref() == owner)
    };
    Ok(owned.then_some(blocks))
}

struct Agent {
    agent_id: String,
    owner: String,
    status: String,
    created: bool,
    run_id: Option<String>,
    folded_through: i64,
    is_main: bool,
    blocks: Option<String>,
}

async fn lock_agents(
    connection: &mut PgConnection,
    scope: &ArchiveScope,
) -> Result<Vec<Agent>, StoreError> {
    let agents = query(
        "SELECT agent_id, product_id, status, creation_state = 'created', run_id, folded_through, parent_agent_id IS NULL, blocks
         FROM view_agent WHERE session_id = $1 AND product_id = $2 ORDER BY agent_id FOR UPDATE",
    )
    .bind(&scope.session_id)
    .bind(&scope.product.id)
    .try_map(|row: PgRow| {
        Ok(Agent {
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
    .fetch_all(connection)
    .await
    .map_err(query_error)?;
    if agents.is_empty() || agents.iter().any(|agent| agent.owner != scope.product.id) {
        return Err(StoreError::InconsistentState);
    }
    Ok(agents)
}

async fn current_archive_blockers(
    connection: &mut PgConnection,
    scope: &ArchiveScope,
    agents: &[Agent],
    has_active_lease: bool,
) -> Result<Option<ArchiveError>, StoreError> {
    let (queued_input_count, has_open_work): (i64, bool) = query_as(
        "SELECT (SELECT count(*) FROM inbox WHERE product_id = $1 AND session_id = $2),
                EXISTS (SELECT 1 FROM delivery_outbox WHERE product_id = $1 AND session_id = $2)
             OR EXISTS (SELECT 1 FROM background_process WHERE product_id = $1 AND session_id = $2)",
    )
    .bind(&scope.product.id)
    .bind(&scope.session_id)
    .fetch_one(connection)
    .await
    .map_err(query_error)?;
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
    connection: &mut PgConnection,
    session: &str,
    before: &[Agent],
) -> Result<Vec<ArchivedRun>, StoreError> {
    let mut stopped = Vec::new();
    for agent in before.iter().filter(|agent| agent.status == "running") {
        let run_id = agent.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
        let (content, digest, version): (String, String, i64) = query_as(
            "SELECT content, content_digest, format_version FROM journal
             WHERE session_id = $1 AND agent_id = $2 AND run_id = $3
               AND type = 'run.ended' AND seq > $4 AND product_id = $5 ORDER BY seq DESC LIMIT 1",
        )
        .bind(session)
        .bind(&agent.agent_id)
        .bind(run_id)
        .bind(agent.folded_through)
        .bind(&agent.owner)
        .fetch_optional(&mut *connection)
        .await
        .map_err(query_error)?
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

async fn database_time(connection: &mut PgConnection) -> Result<f64, StoreError> {
    let now: f64 =
        query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision")
            .fetch_one(connection)
            .await
            .map_err(query_error)?;
    if !now.is_finite() || now < 0.0 {
        return Err(StoreError::InconsistentState);
    }
    Ok(now)
}

async fn archive(
    connection: &mut PgConnection,
    request: ArchiveRequest,
) -> Outcome<ArchivedSession> {
    let session = &request.target.session_id;
    let product = &request.target.product.id;
    let Some(blocks) = authorized_blocks(connection, &request.target).await? else {
        return Ok(Err(ArchiveError::SessionNotFound));
    };
    if !blocks.is_empty() && blocks.iter().all(|block| !block.packed) {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    let request_id = request.target.request_id.as_deref().ok_or(StoreError::InconsistentState)?;
    if let Some(witness) = lifecycle_witness(
        connection, &request.target, &blocks, "session.archived", request_id,
    ).await? {
        let retention_until = archive_replay_retention(&witness, request.close_active)?;
        let agents = lifecycle_agent_ids(connection, &request.target, &blocks).await?;
        return Ok(Ok(ArchivedSession {
            agents,
            rows_packed: 0,
            retention_until,
            stopped: Vec::new(),
            abandoned_processes: Vec::new(),
        }));
    }
    if !blocks.is_empty() {
        return Ok(Err(StoreError::InvalidIdentity.into()));
    }
    // The session lock excludes new claims and mailbox writes. Lock the current
    // lease rows before their agent rows, and sample expiry after both sets lock.
    let leases: Vec<(String, f64)> = query_as(
        "SELECT agent_id, expires_at FROM lease WHERE session_id = $1 AND product_id = $2 ORDER BY agent_id FOR UPDATE",
    )
    .bind(session)
    .bind(product)
    .fetch_all(&mut *connection)
    .await
    .map_err(query_error)?;
    let mut agents = lock_agents(connection, &request.target).await?;
    let stopped = if request.close_active {
        // Creation and Stop deliveries change the agent set and Run state.
        settle_delivery_for_archive(connection, product, session, &request.holder).await?;
        let settled_agents = lock_agents(connection, &request.target).await?;
        for agent in settled_agents.iter().filter(|agent| agent.status == "running") {
            let target = Target {
                session_id: session,
                agent_id: &agent.agent_id,
            };
            // Archiving closes an active Run with no user partial: the batch
            // writes no new model-output text.
            close_current_run(connection, target, product, &request.holder, &Default::default()).await?;
        }
        let stopped = interrupted_runs(connection, session, &agents).await?;
        agents = settled_agents;
        stopped
    } else {
        // An authorisation point comparison (is any lease live right now?) takes
        // the live clock, sampled after both lock sets are held. The expiry
        // sweep below pairs with its own scan instead and uses one statement clock.
        let now = sample_time(connection, concat!("SELECT ", super::database::comparison_now!())).await?;
        let has_active_lease = leases.iter().any(|(_, expires)| *expires > now);
        if let Some(blocked) = current_archive_blockers(connection, &request.target, &agents, has_active_lease).await? {
            return Ok(Err(blocked));
        }
        Vec::new()
    };
    // Release idle lease claims as well as any expired lease rows.
    query("DELETE FROM lease WHERE session_id = $1 AND product_id = $2")
        .bind(session)
        .bind(product)
        .execute(&mut *connection)
        .await
        .map_err(query_error)?;
    let abandoned_processes = if request.close_active {
        settle_delivery_for_archive(connection, product, session, &request.holder).await?;
        let removed = abandon_session_processes(connection, product, session).await?;
        let unsettled: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = $1 AND product_id = $2)
                 OR EXISTS (SELECT 1 FROM background_process WHERE session_id = $1 AND product_id = $2)
                 OR EXISTS (SELECT 1 FROM view_agent WHERE session_id = $1 AND product_id = $2
                            AND (creation_state <> 'created' OR status <> 'idle'))",
        )
        .bind(session)
        .bind(product)
        .fetch_one(&mut *connection)
        .await
        .map_err(query_error)?;
        if unsettled {
            return Err(StoreError::InconsistentState);
        }
        removed
    } else {
        Vec::new()
    };

    let now = database_time(connection).await?;
    let deadline = now + request.retention_seconds;
    if !deadline.is_finite() {
        return Err(StoreError::InvalidIdentity);
    }
    let mut rows_packed = 0usize;
    for agent in &agents {
        let target = Target {
            session_id: session,
            agent_id: &agent.agent_id,
        };
        rows_packed = rows_packed
            .checked_add(
                pack_agent(
                    connection,
                    target,
                    &agent.owner,
                    now,
                    deadline,
                    request.close_active,
                    request.target.request_id.as_deref().filter(|_| agent.is_main),
                )
                .await?,
            )
            .ok_or(StoreError::InconsistentState)?;
    }

    // Removing inbox cascades to its receipt table. A failed cleanup must also
    // undo the archive block and every Run closure made by this request.
    for (sql, expected) in [
        ("DELETE FROM inbox WHERE session_id = $1 AND product_id = $2", None),
        ("DELETE FROM run_identity WHERE session_id = $1 AND product_id = $2", None),
        ("DELETE FROM journal WHERE session_id = $1 AND product_id = $2", Some(rows_packed)),
        ("DELETE FROM hook_boundary_position WHERE session_id = $1 AND product_id = $2", None),
        ("DELETE FROM view_context WHERE session_id = $1 AND product_id = $2", None),
        ("DELETE FROM view_timeline WHERE session_id = $1 AND product_id = $2", None),
        ("DELETE FROM view_agent WHERE session_id = $1 AND product_id = $2", Some(agents.len())),
    ] {
        let removed = query(sql)
            .bind(session)
            .bind(product)
            .execute(&mut *connection)
            .await
            .map_err(query_error)?;
        if expected
            .is_some_and(|count| usize::try_from(removed.rows_affected()).ok() != Some(count))
        {
            return Err(StoreError::InconsistentState);
        }
    }
    query("DELETE FROM view_tool_state WHERE product_id = $1 AND session_id = $2")
        .bind(&request.target.product.id)
        .bind(session)
        .execute(&mut *connection)
        .await
        .map_err(query_error)?;
    Ok(Ok(ArchivedSession {
        agents: agents.into_iter().map(|agent| agent.agent_id).collect(),
        rows_packed,
        retention_until: Some(deadline),
        stopped,
        abandoned_processes,
    }))
}

async fn pack_agent(
    connection: &mut PgConnection,
    target: Target<'_>,
    owner: &str,
    now: f64,
    deadline: f64,
    quiet: bool,
    request_id: Option<&str>,
) -> Result<usize, StoreError> {
    let (head, revision, last_input_at, is_main): (i64, i64, Option<f64>, bool) = query_as(
        "SELECT folded_through, rev, last_input_at, parent_agent_id IS NULL FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3
         AND creation_state = 'created' AND status = 'idle' AND open_model_seq IS NULL",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::InconsistentState)?;
    let seq: i64 = query_scalar(
        "UPDATE view_agent SET journal_head = journal_head + 1
         WHERE session_id = $1 AND product_id = $3 AND parent_agent_id IS NULL AND creation_state = 'created'
           AND journal_head > 0 AND journal_head >= $2 RETURNING journal_head",
    )
    .bind(target.session_id)
    .bind(head)
    .bind(owner)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::InconsistentState)?;
    let marker = ArchiveFact::archive(
        target.session_id, target.agent_id, seq, now, deadline, request_id, quiet,
    );
    insert_facts(connection, target.session_id, owner, &[marker]).await?;
    use super::rewind_fork::{FACT_COLUMNS, decode_fact};

    let rows = query(&format!(
        "SELECT {FACT_COLUMNS} FROM journal
         WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 ORDER BY seq",
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .try_map(decode_fact)
    .fetch_all(&mut *connection)
    .await
    .map_err(query_error)?;
    let historical_rows = query(&format!(
        "SELECT {FACT_COLUMNS} FROM journal j
         WHERE j.session_id = $1 AND j.product_id = $3 AND j.imported
           AND EXISTS (SELECT 1 FROM view_agent main
                       WHERE main.session_id = $1 AND main.agent_id = $2
                         AND main.product_id = $3 AND main.parent_agent_id IS NULL)
           AND NOT EXISTS (SELECT 1 FROM view_agent a WHERE a.product_id = j.product_id
                           AND a.session_id = j.session_id AND a.agent_id = j.agent_id)
         ORDER BY j.seq",
    ))
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .try_map(decode_fact)
    .fetch_all(&mut *connection)
    .await
    .map_err(query_error)?;
    // Read by column name: the row has one more column than sqlx's largest
    // tuple FromRow implementation (16), so a tuple cannot carry it.
    let inbox = query(
        "SELECT i.arrival, i.source_key, i.kind, i.title, i.body, i.wake, i.config,
                i.request_id, i.source_principal, i.metadata, r.received_at, i.attachments,
                i.compaction_intent, i.into_model_input, i.origin, i.requested_wake,
                i.input_format::bigint AS input_format
         FROM inbox AS i LEFT JOIN inbox_receipt AS r USING (arrival)
         WHERE i.session_id = $1 AND i.agent_id = $2 AND i.product_id = $3 ORDER BY i.arrival",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .fetch_all(&mut *connection)
    .await
    .map_err(query_error)?
    .into_iter()
    .map(|row| {
        let string = |name: &'static str| row.try_get::<String, _>(name).map_err(query_error);
        let optional_string =
            |name: &'static str| row.try_get::<Option<String>, _>(name).map_err(query_error);
        let flag = |name: &'static str| row.try_get::<bool, _>(name).map_err(query_error);
        let bytes = |name: &'static str| row.try_get::<Vec<u8>, _>(name).map_err(query_error);
        let wake = flag("wake")?;
        Ok(ArchiveInbox {
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            arrival: row.try_get("arrival").map_err(query_error)?,
            source_key: string("source_key")?,
            kind: string("kind")?,
            title: String::from_utf8(bytes("title")?).map_err(|_| StoreError::InconsistentState)?,
            body: String::from_utf8(bytes("body")?).map_err(|_| StoreError::InconsistentState)?,
            wake: wake && !quiet,
            config: string("config")?,
            request_id: string("request_id")?,
            source_principal: string("source_principal")?,
            metadata: optional_string("metadata")?,
            received_at: row.try_get("received_at").map_err(query_error)?,
            attachments: optional_string("attachments")?,
            compaction_intent: flag("compaction_intent")?,
            into_model_input: flag("into_model_input")?,
            origin: optional_string("origin")?,
            requested_wake: row.try_get::<Option<bool>, _>("requested_wake").map_err(query_error)?
                .or((quiet && wake).then_some(wake)),
            // The declared generation travels with the row, so a restored
            // next-generation input is never read back as a legacy one.
            input_format: Some(row.try_get("input_format").map_err(query_error)?),
        })
    })
    .collect::<Result<Vec<_>, StoreError>>()?;
    let payload = ArchivePayload { rows, inbox, historical_rows, last_input_at };
    payload.validate(target.session_id, target.agent_id, deadline)?;
    let packed = query(
        "INSERT INTO archive_block (session_id, agent_id, product_id, payload, retention_until, packed_at, rev,
                                    creation_request_id, creation_content_digest, fork_request_id, is_main)
         VALUES ($1, $2, $3, $4, $5, $6, $7,
                 (SELECT creation_request_id FROM view_agent
                  WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND parent_agent_id IS NULL),
                 (SELECT creation_content_digest FROM view_agent
                  WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND parent_agent_id IS NULL),
                 (SELECT fork_request_id FROM journal
                  WHERE session_id = $1 AND agent_id = $2 AND product_id = $3
                    AND fork_request_id IS NOT NULL), $8)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .bind(payload.encode()?)
    .bind(deadline)
    .bind(now)
    .bind(revision)
    .bind(is_main)
    .execute(connection)
    .await
    .map_err(query_error)?;
    if packed.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(payload.rows.len() + payload.historical_rows.len())
}

async fn insert_facts(
    connection: &mut PgConnection,
    session_id: &str,
    owner: &str,
    rows: &[ArchiveFact],
) -> Result<(), StoreError> {
    let fork_request_ids = rows.iter().map(|fact| {
        if fact.kind != "session.forked" || fact.imported {
            return Ok(None);
        }
        verified_content(fact)?["request_id"]
            .as_str()
            .filter(|id| !id.is_empty() && !id.contains('\0'))
            .map(|id| Some(id.to_owned()))
            .ok_or(StoreError::InconsistentState)
    }).collect::<Result<Vec<_>, StoreError>>()?;
    let inserted: i64 = query_scalar(
        "WITH recorded AS (
         INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
                              format_version, content, content_digest, call_id, commit_first_seq,
                              commit_revision, delivery_digest, imported, fork_request_id, product_id)
         SELECT $1, facts.*, $18 FROM unnest($2::text[], $3::bigint[], $4::text[], $5::text[], $6::bigint[],
           $7::text[], $8::double precision[], $9::bigint[], $10::text[], $11::text[], $12::text[],
           $13::bigint[], $14::bigint[], $15::text[], $16::boolean[], $17::text[]) AS facts
         RETURNING type, run_id
         ), registered AS (
         INSERT INTO run_identity (product_id, session_id, run_id)
         SELECT $18, $1, run_id FROM recorded WHERE type = 'run.started'
         ) SELECT count(*) FROM recorded",
    )
    .bind(session_id)
    .bind(rows.iter().map(|row| row.agent_id.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.seq).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.kind.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.run_id.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.step).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.source_key.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.occurred_at).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.format_version).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.content.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.content_digest.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.call_id.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.commit_first_seq).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.commit_revision).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.delivery_digest.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.imported).collect::<Vec<_>>())
    .bind(fork_request_ids)
    .bind(owner)
    .fetch_one(connection)
    .await
    .map_err(query_error)?;
    if usize::try_from(inserted).ok() != Some(rows.len()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn unarchive(
    connection: &mut PgConnection,
    scope: ArchiveScope,
    masks: &crate::store::step_mask::MaskState,
) -> Outcome<Vec<String>> {
    let session = &scope.session_id;
    let Some(blocks) = authorized_blocks(connection, &scope).await? else {
        return Ok(Err(ArchiveError::SessionNotFound));
    };
    if let Some(request_id) = scope.request_id.as_deref()
        && lifecycle_witness(connection, &scope, &blocks, "session.restored", request_id)
            .await?.is_some()
    {
        return Ok(Ok(lifecycle_agent_ids(connection, &scope, &blocks).await?));
    }
    if blocks.is_empty() || blocks.iter().any(|block| !block.packed) {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    let now = database_time(connection).await?;
    let mut bundles = Vec::with_capacity(blocks.len());
    let mut head = 0;
    for block in &blocks {
        let payload = read_packed(connection, &scope, block).await?;
        // Only the main agent's block carries the creation locator; a cleared
        // one keeps the column but is never restored (it has no payload).
        let (creation_request_id, creation_content_digest): (Option<String>, Option<Vec<u8>>) = query_as(
            "SELECT creation_request_id, creation_content_digest FROM archive_block WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
        )
        .bind(session)
        .bind(&block.agent_id)
        .bind(&scope.product.id)
        .fetch_one(&mut *connection)
        .await
        .map_err(query_error)?;
        let archived_seq = payload
            .rows
            .last()
            .ok_or(StoreError::InconsistentState)?
            .seq;
        head = head.max(archived_seq);
        bundles.push((block, payload, archived_seq, creation_request_id, creation_content_digest));
    }
    for (block, mut payload, archived_seq, creation_request_id, creation_content_digest) in bundles {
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
        let archived_rows = payload.rows.len();
        payload.rows.push(marker);
        // CF-30: the fold replays the configuration in journal order and
        // freezes one mask per step; every rebuilt card takes its own step's.
        let factory = masks.factory();
        let projection = ArchiveProjection::fold_with_masks(
            &scope.product.id, &payload.rows[..archived_rows], factory.as_ref(),
        )?;
        // A restore rewrites this session's history: nothing cached for it
        // from before is trusted.
        masks.forget_session(&scope.session_id);
        insert_facts(connection, target.session_id, &scope.product.id, &payload.rows).await?;
        if !payload.historical_rows.is_empty() {
            insert_facts(connection, target.session_id, &scope.product.id, &payload.historical_rows).await?;
        }
        replay::restore(connection, &scope.product.id, target, &payload.rows[..archived_rows]).await?;
        super::compaction::project_imported_archives(connection, &scope.product.id, &payload.historical_rows, revision).await?;
        restore_receipts(connection, target, &scope.product.id, &payload.rows[..archived_rows]).await?;
        rebuild(
            connection,
            target,
            &scope.product.id,
            head,
            revision,
            projection,
            creation_request_id.as_deref(),
            creation_content_digest.as_deref(),
            payload.last_input_at,
        )
        .await?;
        rebuild_process_directory(connection, target, &scope.product.id, &payload, head).await?;
        for fact in payload.rows[..archived_rows].iter().filter(|fact| {
            !fact.imported && fact.kind == "input.received" && fact.run_id.is_some()
        }) {
            let content: Value = serde_json::from_str(&fact.content)
                .map_err(|_| StoreError::InconsistentState)?;
            if content["compaction_intent"] == true || content["input"]["kind"] == "compact" {
                record_compaction_input(
                    connection, target, &scope.product.id,
                    fact.run_id.as_deref().ok_or(StoreError::InconsistentState)?,
                    fact.seq, &fact.content, fact.format_version,
                ).await?;
            }
        }
        restore_inbox(connection, target, &scope.product.id, &payload.inbox).await?;
    }
    let updated = query(
        "UPDATE view_agent SET journal_head = $2, process_directory_rev = $2, process_directory_generation = $2
         WHERE session_id = $1 AND product_id = $3 AND parent_agent_id IS NULL AND folded_through <= $2",
    )
    .bind(session)
    .bind(head)
    .bind(&scope.product.id)
    .execute(&mut *connection)
    .await
    .map_err(query_error)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    let removed = query("DELETE FROM archive_block WHERE session_id = $1 AND product_id = $2")
        .bind(session)
        .bind(&scope.product.id)
        .execute(connection)
        .await
        .map_err(query_error)?;
    if usize::try_from(removed.rows_affected()).ok() != Some(blocks.len()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(Ok(blocks.into_iter().map(|block| block.agent_id).collect()))
}

async fn rebuild_process_directory(
    connection: &mut PgConnection,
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
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, FALSE, $16, $17)",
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
                .bind(start.note.as_bytes())
                .bind(&start.command)
                .bind(&start.cwd)
                .bind(start.log_path.as_deref().map(str::as_bytes))
                .bind(start.seq)
                .bind(start.occurred_at)
                .bind(start.started_at)
                .bind(revision)
                .execute(&mut *connection)
                .await
                .map_err(query_error)?;
            }
            ProcessDirectoryFact::Settlement(notice) => {
                query(
                    "UPDATE view_process_directory
                     SET outcome = $7, started_at = COALESCE($8, started_at),
                         finished_at = $9, duration_ms = $10
                     WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND process_id = $4
                       AND device_id = $5 AND call_id = $6",
                )
                .bind(owner)
                .bind(target.session_id)
                .bind(target.agent_id)
                .bind(&notice.process_id)
                .bind(&notice.device_id)
                .bind(&notice.call_id)
                .bind(notice.outcome.as_str())
                .bind(notice.started_at)
                .bind(notice.finished_at)
                .bind(notice.duration_ms)
                .execute(&mut *connection)
                .await
                .map_err(query_error)?;
            }
        }
    }
    Ok(())
}

async fn rebuild(
    connection: &mut PgConnection,
    target: Target<'_>,
    owner: &str,
    head: i64,
    revision: i64,
    projection: ArchiveProjection<'_>,
    creation_request_id: Option<&str>,
    creation_content_digest: Option<&[u8]>,
    last_input_at: Option<f64>,
) -> Result<(), StoreError> {
    let state = projection.agent;
    let declared_main = state.parent_agent_id.is_none();
    let dispatch_run = state.encode_dispatch_run();
    let config = state.config.as_ref().map(crate::store::journal::canonical_object);
    let inherited_subagents = state.encode_inherited_subagents()?;
    let config_sources = state.encode_config_sources();
    let restored = query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state, status,
             metadata, folded_through, journal_head, rev, timeline_reset_rev, agent_rev, inbox_rev, run_id, step,
             last_step_end_seq, last_title, started_at, finished_at, last_outcome, last_reason,
             last_completed, config, config_seq, config_request_id, config_occurred_at, source_principal,
             parent_call_id, definition_name, task_title, processes_rev, tool_sources, creation_request_id,
             inherited_subagents, config_sources, subagent_result, last_input_at, rewind_seq, creation_content_digest,
             dispatch_run, first_round_started_at, first_round_finished_at, answer_seq, agent_name, model_metrics, compaction_archives)
         VALUES ($1, $2, $3, $4, 'created', 'idle', $5, $6,
                 CASE WHEN $4::text IS NULL THEN $6 ELSE 0 END,
                 $7, $7, $7, $7, $8, $9, $10, $11,
                 $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $7, $25, $26, $27, $28::text::jsonb, $29, $30, $31, $32, $33::text::jsonb, $34, $35, $36, $37, $38, $39)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(owner)
    .bind(state.parent_agent_id)
    .bind(state.metadata)
    .bind(head)
    .bind(revision)
    .bind(state.run_id)
    .bind(state.step)
    .bind(state.last_step_end)
    .bind(state.title.as_deref().map(str::as_bytes))
    .bind(state.started)
    .bind(state.finished)
    .bind(state.outcome)
    .bind(state.reason)
    .bind(state.completed)
    .bind(config)
    .bind(state.config_seq)
    .bind(state.config_request_id)
    .bind(state.config_at)
    .bind(state.source)
    .bind(state.parent_call_id)
    .bind(state.definition_name)
    .bind(state.task_title.as_deref().map(str::as_bytes))
    .bind(state.tool_sources.encode()?)
    // The creation locator comes back with the main row, so a creation retry
    // after a restore still finds the session it made.
    .bind(creation_request_id)
    .bind(inherited_subagents)
    .bind(config_sources)
    .bind(state.subagent_result.as_deref().map(str::as_bytes))
    .bind(last_input_at)
    .bind(state.rewind_seq)
    .bind(creation_content_digest)
    .bind(dispatch_run)
    .bind(state.first_round_started_at)
    .bind(state.first_round_finished_at)
    .bind(state.answer_seq)
    // BL-30: the agent name comes back from `session.created`, NULL on an older row.
    .bind(state.agent_name).bind(state.model_metrics).bind(state.compaction_archives.encode()?)
    .execute(&mut *connection)
    .await
    .map_err(query_error)?;
    if restored.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    super::tool_state::install(
        connection, owner, target.session_id, target.agent_id, &projection.tool_state, false,
    ).await?;
    let context = projection.context;
    if !context.is_empty() {
        let inserted = query(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, state, message, product_id)
             SELECT $1, $2, seq, idx, key, last_seq, state, message, $9
             FROM unnest($3::bigint[], $4::bigint[], $5::text[], $6::bigint[], $7::text[], $8::text[])
                 AS x(seq, idx, key, last_seq, state, message)",
        )
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(context.iter().map(|entry| entry.seq).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.idx).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.last_seq).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.state()).collect::<Vec<_>>())
        .bind(context.iter().map(|entry| entry.message.as_deref()).collect::<Vec<_>>())
        .bind(owner)
        .execute(&mut *connection)
        .await
        .map_err(query_error)?;
        if usize::try_from(inserted.rows_affected()).ok() != Some(context.len()) {
            return Err(StoreError::InconsistentState);
        }
    }
    let revision = unsigned(revision)?;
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
                rev: revision,
                run_id: fact.run_id.as_deref(),
                step: optional_unsigned(fact.step)?,
                kind: &fact.kind,
                content: &fact.timeline_content(&projection.legacy_run_usage)?,
                occurred_at: fact.occurred_at,
            },
            declared_main,
            mask.as_ref(),
        )
        .await?;
    }
    Ok(())
}

async fn restore_inbox(
    connection: &mut PgConnection,
    target: Target<'_>,
    owner: &str,
    inbox: &[ArchiveInbox],
) -> Result<(), StoreError> {
    if inbox.is_empty() {
        return Ok(());
    }
    let (messages, receipts): (i64, i64) = query_as(
        "WITH packed AS MATERIALIZED (
            SELECT * FROM unnest($3::bigint[], $4::text[], $5::text[], $6::bytea[], $7::bytea[],
                $8::boolean[], $9::text[], $10::text[], $11::text[], $12::text[], $13::double precision[],
                $14::text[], $15::boolean[], $16::boolean[], $17::text[], $18::boolean[], $19::smallint[])
            AS x(arrival, source_key, kind, title, body, wake, config, request_id, source_principal,
                 metadata, received_at, attachments, compaction_intent, into_model_input, origin, requested_wake,
                 input_format)
         ), messages AS (
            INSERT INTO inbox (session_id, agent_id, arrival, source_key, kind, title, body, wake,
                               config, request_id, source_principal, metadata, attachments,
                               compaction_intent, into_model_input, origin, requested_wake, input_format, product_id) OVERRIDING SYSTEM VALUE
            SELECT $1, $2, arrival, source_key, kind, title, body, wake, config, request_id, source_principal,
                   metadata, attachments, compaction_intent, into_model_input, origin, requested_wake, input_format, $20
            FROM packed RETURNING arrival
         ), receipts AS (
            INSERT INTO inbox_receipt (arrival, received_at)
            SELECT arrival, received_at FROM messages JOIN packed USING (arrival)
            WHERE received_at IS NOT NULL RETURNING arrival
         ) SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM receipts)",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(inbox.iter().map(|item| item.arrival).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.source_key.as_str()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.kind.as_str()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.title.as_bytes()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.body.as_bytes()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.wake).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.config.as_str()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.request_id.as_str()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.source_principal.as_str()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.metadata.as_deref()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.received_at).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.attachments.as_deref()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.compaction_intent).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.into_model_input).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.origin.as_deref()).collect::<Vec<_>>())
    .bind(inbox.iter().map(|item| item.requested_wake).collect::<Vec<_>>())
    // A bundle predating the generation column restores as legacy input, the
    // only contract such a bundle was written under. Any other generation is
    // not a declared contract and cannot be restored.
    .bind(
        inbox
            .iter()
            .map(|item| match item.input_format.unwrap_or(1) {
                1 => Ok(1i16),
                2 => Ok(2i16),
                3 => Ok(3i16),
                _ => Err(StoreError::InconsistentState),
            })
            .collect::<Result<Vec<_>, StoreError>>()?,
    )
    .bind(owner)
    .fetch_one(connection)
    .await
    .map_err(query_error)?;
    if usize::try_from(messages).ok() != Some(inbox.len())
        || usize::try_from(receipts).ok()
            != Some(
                inbox
                    .iter()
                    .filter(|item| item.received_at.is_some())
                    .count(),
            )
    {
        return Err(StoreError::InconsistentState);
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
    connection: &mut PgConnection,
    scope: &ArchiveScope,
    block: &Block,
) -> Result<ArchivePayload, StoreError> {
    let raw: Vec<u8> = query_scalar(
        "SELECT payload FROM archive_block WHERE session_id = $1 AND agent_id = $2 AND product_id = $3",
    )
    .bind(&scope.session_id)
    .bind(&block.agent_id)
    .bind(&scope.product.id)
    .fetch_one(connection)
    .await
    .map_err(query_error)?;
    let deadline = block.deadline.filter(|until| until.is_finite()).ok_or(StoreError::InconsistentState)?;
    let payload = ArchivePayload::decode(&raw)?;
    payload.validate(&scope.session_id, &block.agent_id, deadline)?;
    Ok(payload)
}

async fn lifecycle_agent_ids(
    connection: &mut PgConnection,
    scope: &ArchiveScope,
    blocks: &[Block],
) -> Result<Vec<String>, StoreError> {
    if !blocks.is_empty() {
        return Ok(blocks.iter().map(|block| block.agent_id.clone()).collect());
    }
    query_scalar(
        "SELECT agent_id FROM view_agent WHERE product_id = $1 AND session_id = $2 ORDER BY view_agent.agent_id",
    )
    .bind(&scope.product.id)
    .bind(&scope.session_id)
    .fetch_all(connection)
    .await
    .map_err(query_error)
}

async fn lifecycle_witness(
    connection: &mut PgConnection,
    scope: &ArchiveScope,
    blocks: &[Block],
    kind: &str,
    request_id: &str,
) -> Result<Option<Value>, StoreError> {
    if blocks.is_empty() {
        let fact: Option<(String, String, i64)> = query_as(
            "SELECT content, content_digest, format_version FROM journal
             WHERE product_id = $1 AND session_id = $2 AND type = $3 AND NOT imported
               AND content::json ->> 'request_id' = $4",
        )
        .bind(&scope.product.id)
        .bind(&scope.session_id)
        .bind(kind)
        .bind(request_id)
        .fetch_optional(connection)
        .await
        .map_err(query_error)?;
        return fact.map(|(content, digest, format)| {
            checked_fields(&content, &digest, format)?;
            serde_json::from_str(&content).map_err(|_| StoreError::InconsistentState)
        }).transpose();
    }
    for block in blocks.iter().filter(|block| block.packed) {
        let payload = read_packed(connection, scope, block).await?;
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
    connection: &mut PgConnection,
    scope: ArchiveScope,
    allowed: bool,
) -> Outcome<Vec<String>> {
    let Some(blocks) = authorized_blocks(connection, &scope).await? else {
        return Ok(Err(ArchiveError::SessionNotFound));
    };
    if !blocks.is_empty() && blocks.iter().all(|block| !block.packed) {
        return Ok(Err(ArchiveError::SessionNotFound));
    }
    if !allowed {
        return Ok(Err(ArchiveError::DeleteDisabled));
    }
    if blocks.is_empty() {
        return Ok(Err(ArchiveError::SessionNotArchived));
    }
    clear_payloads(connection, &scope.session_id, &scope.product.id, &blocks, false).await?;
    Ok(Ok(blocks.into_iter().map(|block| block.agent_id).collect()))
}

async fn clear_payloads(
    connection: &mut PgConnection,
    session: &str,
    product: &str,
    blocks: &[Block],
    expired_only: bool,
) -> Result<usize, StoreError> {
    let mut agents = Vec::new();
    let mut deadlines = Vec::new();
    for block in blocks {
        match (block.packed, block.deadline) {
            (true, Some(deadline)) if deadline.is_finite() => {
                agents.push(block.agent_id.as_str());
                deadlines.push(deadline);
            }
            (false, None) => {}
            _ => return Err(StoreError::InconsistentState),
        }
    }
    if agents.is_empty() {
        return Ok(0);
    }
    let cleared = query(
        concat!("UPDATE archive_block AS b SET payload = NULL, retention_until = NULL, creation_content_digest = NULL
         FROM unnest($2::text[], $3::double precision[]) AS seen(agent_id, deadline)
         WHERE b.session_id = $1 AND b.agent_id = seen.agent_id AND b.payload IS NOT NULL
           AND b.retention_until = seen.deadline AND b.product_id = $5
           AND (NOT $4 OR b.retention_until <= ", super::database::comparison_now!(), ")"),
    )
    .bind(session)
    .bind(&agents)
    .bind(deadlines)
    .bind(expired_only)
    .bind(product)
    .execute(connection)
    .await
    .map_err(query_error)?;
    if usize::try_from(cleared.rows_affected()).ok() != Some(agents.len()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(agents.len())
}

async fn expiry_page(
    connection: &mut PgConnection,
    after: Option<ArchiveExpiryCursor>,
) -> Result<Vec<ArchiveExpiryCursor>, StoreError> {
    const FIRST: &str = concat!("SELECT retention_until, session_id, agent_id, product_id FROM archive_block
        WHERE payload IS NOT NULL AND retention_until IS NOT NULL
          AND retention_until <= ", super::database::comparison_now!("statement_timestamp"), "
        ORDER BY retention_until, session_id, agent_id, product_id LIMIT $1");
    const FOLLOWING: &str = concat!("SELECT retention_until, session_id, agent_id, product_id FROM archive_block
        WHERE payload IS NOT NULL AND retention_until IS NOT NULL
          AND retention_until <= ", super::database::comparison_now!("statement_timestamp"), "
          AND (retention_until, session_id, agent_id, product_id) > ($2, $3, $4, $5)
        ORDER BY retention_until, session_id, agent_id, product_id LIMIT $1");
    let limit = ARCHIVE_EXPIRY_PAGE as i64;
    let query = match after {
        Some(after) => query(FOLLOWING)
            .bind(limit)
            .bind(after.retention_until)
            .bind(after.session_id)
            .bind(after.agent_id)
            .bind(after.product_id.ok_or(StoreError::InvalidIdentity)?),
        None => query(FIRST).bind(limit),
    };
    query
        .try_map(|row: PgRow| {
            Ok(ArchiveExpiryCursor {
                retention_until: row.try_get(0)?,
                session_id: row.try_get(1)?,
                agent_id: row.try_get(2)?,
                product_id: Some(row.try_get(3)?),
            })
        })
        .fetch_all(connection)
        .await
        .map_err(query_error)
}

async fn purge_session(connection: &mut PgConnection, session: &str, product: &str) -> Result<usize, StoreError> {
    let blocks = lock_blocks(connection, session, product).await?;
    // The same sampling source as `expiry_page`: the candidates of this page
    // were selected by one statement clock, so the re-check reads that clock
    // too, and a page never mixes two. PostgreSQL is the only provider with
    // two clocks to choose between; MySQL and SQLite already compare with
    // their single statement clock on both sides.
    let now = sample_time(connection, concat!("SELECT ", super::database::comparison_now!("statement_timestamp"))).await?;
    if blocks
        .iter()
        .any(|block| !block.packed || block.deadline.is_none_or(|until| until > now))
    {
        return Ok(0);
    }
    clear_payloads(connection, session, product, &blocks, true).await
}


/// One clock sample, read in a statement of its own. The caller builds the
/// `SELECT` around the `comparison_now!` expansion its comparison's role needs.
async fn sample_time(connection: &mut PgConnection, select_now: &'static str) -> Result<f64, StoreError> {
    query_scalar(select_now)
        .fetch_one(connection)
        .await
        .map_err(query_error)
}
