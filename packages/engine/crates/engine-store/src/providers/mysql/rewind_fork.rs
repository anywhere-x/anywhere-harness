//! Rewrite hot history and publish its cold-folded projections in one transaction.

use sqlx_core::{query::query, query_scalar::query_scalar, row::Row};
use sqlx_mysql::{MySqlConnection, MySqlRow};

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
    admission::product_predicate,
    database::{Checkout, MysqlProvider, WriteStage, backend, comparison_now},
    observe::{TimelineFact, project_timeline_fact},
    run_facts::journal_source_matches,
    run_state::{Target, db_time, sql_sequence, unsigned},
};

macro_rules! select_facts {
    ($suffix:expr) => {
        concat!(
            "SELECT session_id COLLATE utf8mb4_0900_ai_ci AS session_id,
                agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, seq,
                type COLLATE utf8mb4_0900_ai_ci AS kind, run_id COLLATE utf8mb4_0900_ai_ci AS run_id,
                step, source_key COLLATE utf8mb4_0900_ai_ci AS source_key, occurred_at,
                format_version, content, content_digest, call_id COLLATE utf8mb4_0900_ai_ci AS call_id,
                commit_first_seq, commit_revision, imported,
                CONVERT(delivery_digest USING utf8mb4) COLLATE utf8mb4_0900_ai_ci AS delivery_digest
             FROM journal ",
            $suffix
        )
    };
}

impl RewindForkStore for MysqlProvider {
    async fn rewind_session(&self, request: SessionRewind<'_>) -> Result<RewindCommit, RewindForkError> {
        self.write_rewind(RewindRequest::from_checkpoint(request)?).await
    }

    async fn fork_session(&self, input: SessionFork<'_>) -> Result<ForkOutcome, RewindForkError> {
        use sha2::{Digest, Sha256};

        let request = SessionForkRequest::try_from(input)?;
        let identity = serde_json::to_vec(&[input.product.product_id, input.request_id])
            .map_err(|_| StoreError::InvalidIdentity)?;
        let fence = format!("session-fork-request:{:x}", Sha256::digest(identity));
        let mut stage = WriteStage::default();
        let outcome = self.bounded(async {
            let mut conn = self.begin_locked_pair(input.source_session_id, &fence).await?;
            let result = fork_current(&mut conn, &request, &self.masks).await;
            let has_writes = matches!(&result, Ok(ForkOutcome::Forked { .. }));
            finish(&mut stage, conn, result, has_writes).await
        }).await;
        stage.classify(outcome)?
    }
}

impl MysqlProvider {
    async fn write_rewind(&self, request: RewindRequest) -> Result<RewindCommit, RewindForkError> {
        let mut stage = WriteStage::default();
        let outcome = self.bounded(async {
            let mut conn = self.begin_locked(&request.session_id).await?;
            let result = rewind(&mut conn, request, &self.masks).await;
            finish(&mut stage, conn, result, true).await
        }).await;
        stage.classify(outcome)?
    }
}

async fn fork_current(
    conn: &mut MySqlConnection,
    request: &SessionForkRequest,
    masks: &crate::store::step_mask::MaskState,
) -> Result<ForkOutcome, RewindForkError> {
    verify_product(conn, &request.product).await?;
    let product = &request.product.id;
    let existing: Option<Vec<u8>> = query_scalar(
        "SELECT payload FROM archive_block WHERE product_id = ? AND payload IS NOT NULL
           AND fork_request_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))",
    ).bind(product).bind(&request.request_id).fetch_optional(&mut *conn).await.map_err(backend)?;
    if let Some(packed) = existing {
        let payload = ArchivePayload::decode(&packed)?;
        let fact = payload.rows.iter().find(|fact| fact.kind == "session.forked" && !fact.imported)
            .ok_or(StoreError::InconsistentState)?;
        return Ok(request.replay(fact)?);
    }
    let marker = query(select_facts!(
        "WHERE product_id = ? AND session_fork_request_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))"
    )).bind(product).bind(&request.request_id).try_map(decode_fact)
        .fetch_optional(&mut *conn).await.map_err(backend)?;
    if let Some(marker) = marker {
        return Ok(request.replay(&marker)?);
    }
    let session = &request.source_session_id;
    if !matches!(archive_gate(conn, session, product).await?, ArchiveGate::Hot) {
        return Err(RewindForkError::SessionNotFound);
    }
    let agent = find_agent(conn, session, product, None).await?
        .filter(|agent| agent.owner == *product)
        .ok_or(RewindForkError::SessionNotFound)?.id;
    let source = Target { session_id: session, agent_id: &agent };
    if !terminal_at(conn, source, product, request.through).await?
        || inside_dead_zone(conn, source, product, request.through).await?
    {
        return Err(RewindForkError::NotABoundary);
    }
    let seq = request.through.checked_add(1).ok_or(StoreError::InconsistentState)?;
    let destination = super::admission::fresh_unmarked_session_id(conn, product).await?;
    let target = Target { session_id: &destination, agent_id: &agent };
    let now = db_time(conn).await?;
    let mut main = verified_prefix(conn, source, product, request.through).await?;
    let origin = fact_by_source(conn, source, product, &session_fork_source_key(session)).await?;
    let origin = origin.as_ref().map(ForkOrigin::read).transpose()?;
    let inherited = inherited_subagents(session, &main, origin.as_ref())?;
    for fact in &mut main {
        fact.session_id.clone_from(&destination);
        fact.imported = true;
    }
    let marker = request.marker(&destination, &agent, seq, now, inherited);
    main.push(marker);
    let factory = masks.factory();
    let projection = ArchiveProjection::fold_with_masks(product, &main, factory.as_ref())?;
    // The memo is keyed by session: the history was rewritten under the
    // destination id, so nothing cached for that session may be trusted.
    masks.forget_session(&destination);
    let copied = query(
        "INSERT INTO journal (session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
                              format_version, content, content_digest, call_id, commit_first_seq,
                              commit_revision, delivery_digest, imported, product_id)
         SELECT ?, agent_id, seq, type, run_id, step, source_key, occurred_at, format_version, content,
                content_digest, call_id, commit_first_seq, commit_revision, delivery_digest, TRUE, product_id
         FROM journal WHERE product_id = ? AND session_id = ? AND seq BETWEEN 1 AND ?",
    ).bind(&destination).bind(product).bind(session).bind(request.through)
        .execute(&mut *conn).await.map_err(backend)?;
    let count = unsigned(request.through)?;
    if copied.rows_affected() != count {
        return Err(StoreError::InconsistentState.into());
    }
    query(
        "INSERT INTO run_identity (product_id, session_id, run_id)
         SELECT product_id, session_id, run_id FROM journal
         WHERE product_id = ? AND session_id = ? AND type = 'run.started'",
    )
    .bind(product)
    .bind(&destination)
    .execute(&mut *conn)
    .await
    .map_err(super::internal_inbox::identity_insert_error)?;
    super::archive::insert_fact(conn, product, main.last().ok_or(StoreError::InconsistentState)?).await?;
    install_projection(conn, target, product, projection, seq, 1, true).await?;
    let historical = query(select_facts!(
        "WHERE product_id = ? AND session_id = ? AND agent_id <> ? AND type = 'context.compaction' ORDER BY seq"
    )).bind(product).bind(&destination).bind(&agent)
        .try_map(decode_fact).fetch_all(&mut *conn).await.map_err(backend)?;
    super::compaction::project_imported_archives(conn, product, &historical, 1).await?;
    Ok(ForkOutcome::Forked {
        session_id: destination,
        agent_id: agent,
        copied_rows: count,
        up_to_seq: count,
    })
}

async fn finish<T>(
    stage: &mut WriteStage,
    conn: Checkout,
    result: Result<T, RewindForkError>,
    has_writes: bool,
) -> Result<Result<T, RewindForkError>, StoreError> {
    match result {
        Ok(value) => {
            stage.commit(conn, has_writes).await?;
            Ok(Ok(value))
        }
        // Dropping the checkout rolls back before releasing the session locks.
        Err(RewindForkError::Store(error)) => Err(error),
        Err(rejection) => Ok(Err(rejection)),
    }
}

async fn rewind(
    conn: &mut MySqlConnection,
    mut request: RewindRequest,
    masks: &crate::store::step_mask::MaskState,
) -> Result<RewindCommit, RewindForkError> {
    verify_product(conn, &request.product).await?;
    match archive_gate(conn, &request.session_id, &request.product.id).await? {
        ArchiveGate::Hot => {}
        ArchiveGate::Owned => return Err(StoreError::SessionArchived.into()),
    }
    let agent = find_agent(conn, &request.session_id, &request.product.id, None)
        .await?
        .filter(|agent| agent.owner == request.product.id)
        .ok_or(RewindForkError::SessionNotFound)?;
    request.agent_id.clone_from(&agent.id);
    let target = Target {
        session_id: &request.session_id,
        agent_id: &request.agent_id,
    };
    verify_creation(conn, target, &agent).await?;
    if agent.parent.is_some() {
        return Err(rejected(RewindRejection::Subagent));
    }

    // A marker in a dead zone still witnesses the original commit.
    if let Some(existing) = fact_by_source(conn, target, &request.product.id, &request.source_key).await? {
        return Err(RewindForkError::RewindRejected {
            reason: RewindRejection::Duplicate,
            receipt: request.replayed_receipt(&existing)?,
        });
    }

    // Lease acquisition, including before run.started, takes this session lock.
    if agent.status != "idle" || active_lease(conn, target, &request.product.id).await? {
        return Err(RewindForkError::AgentBusy);
    }
    if has_pending_work(conn, target, &request.product.id).await? {
        return Err(RewindForkError::AgentBusy);
    }
    let to_seq =
        i64::try_from(request.to_seq).map_err(|_| rejected(RewindRejection::NotABoundary))?;
    if to_seq != 0 && !terminal_at(conn, target, &request.product.id, to_seq).await? {
        return Err(rejected(RewindRejection::NotABoundary));
    }
    if inside_dead_zone(conn, target, &request.product.id, to_seq).await? {
        return Err(rejected(RewindRejection::DeadZone));
    }
    let head = journal_head(conn, target, &request.product.id).await?;
    if head != agent.head || head < 1 {
        return Err(StoreError::InconsistentState.into());
    }
    let revision = agent
        .revision
        .checked_add(1)
        .filter(|rev| *rev > 0)
        .ok_or(StoreError::InconsistentState)?;
    let mut rows = verified_prefix(conn, target, &request.product.id, head).await?;
    let product_id = &request.product.id;
    let allocation_head = super::commit::read_session_head(conn, product_id, target.session_id).await?;
    let reserved = super::commit::reserve_session_head(
        conn, product_id, target.session_id, allocation_head, unsigned(head)?, 1,
    ).await?;
    let seq = sql_sequence(reserved + 1)?;
    rows.push(request.marker(seq, db_time(conn).await?));
    let factory = masks.factory();
    let projection = ArchiveProjection::fold_with_masks(product_id, &rows, factory.as_ref())?;
    // A rewind hides part of the history and rebuilds the rest: the rebuilt
    // sequences can name other configurations than before. The memo is keyed
    // by session, so the session id is what is dropped.
    masks.forget_session(target.session_id);
    insert_fact(conn, product_id, rows.last().ok_or(StoreError::InconsistentState)?).await?;
    install_projection(
        conn,
        target,
        product_id,
        projection,
        seq,
        revision,
        false,
    )
    .await?;
    Ok(RewindCommit {
        receipt: request.receipt(seq)?,
        timeline_reset: TimelineReset { revision },
    })
}

fn rejected(reason: RewindRejection) -> RewindForkError {
    RewindForkError::RewindRejected {
        reason,
        receipt: None,
    }
}

async fn has_pending_work(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<bool, StoreError> {
    query_scalar(
        "SELECT blocks IS NOT NULL OR EXISTS (
             SELECT 1 FROM inbox WHERE product_id = ? AND session_id = ? AND agent_id = ?
         ) FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ?",
    )
    .bind(product_id).bind(target.session_id).bind(target.agent_id)
    .bind(product_id).bind(target.session_id).bind(target.agent_id)
    .fetch_one(conn)
    .await
    .map_err(backend)
}

async fn verify_product(
    conn: &mut MySqlConnection,
    product: &VerifiedProduct,
) -> Result<(), StoreError> {
    // Check the current generation and expiry after acquiring the session locks.
    // NOWAIT prevents using a timestamp sampled before a product lock wait.
    query_scalar::<_, i64>(concat!(
        "SELECT CAST(1 AS SIGNED) FROM products AS p",
        product_predicate!(),
        " FOR SHARE OF p NOWAIT"
    ))
    .bind(&product.id)
    .bind(product.auth_version)
    .bind(product.key_version)
    .bind(product.expires_at)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    Ok(())
}

enum ArchiveGate {
    Hot,
    Owned,
}

async fn archive_gate(
    conn: &mut MySqlConnection,
    session: &str,
    owner: &str,
) -> Result<ArchiveGate, StoreError> {
    let archived: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND product_id = ?)",
    )
    .bind(session)
    .bind(owner)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    Ok(if archived { ArchiveGate::Owned } else { ArchiveGate::Hot })
}

struct Agent {
    id: String,
    owner: String,
    parent: Option<String>,
    status: String,
    head: i64,
    revision: i64,
}

async fn find_agent(
    conn: &mut MySqlConnection,
    session: &str,
    product_id: &str,
    agent: Option<&str>,
) -> Result<Option<Agent>, StoreError> {
    const COLUMNS: &str = "SELECT agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id,
                product_id COLLATE utf8mb4_0900_ai_ci AS product_id,
                parent_agent_id COLLATE utf8mb4_0900_ai_ci AS parent_agent_id,
                status COLLATE utf8mb4_0900_ai_ci AS status, folded_through, rev
         FROM view_agent WHERE creation_state = 'created' AND product_id = ? AND";
    let sql = if agent.is_some() {
        format!("{COLUMNS} session_id = ? AND agent_id = ?")
    } else {
        format!("{COLUMNS} main_session_id = ?")
    };
    let mut statement = query(&sql).bind(product_id).bind(session);
    if let Some(agent) = agent {
        statement = statement.bind(agent);
    }
    statement
        .try_map(|row: MySqlRow| {
            Ok(Agent {
                id: row.try_get("agent_id")?,
                owner: row.try_get("product_id")?,
                parent: row.try_get("parent_agent_id")?,
                status: row.try_get("status")?,
                head: row.try_get("folded_through")?,
                revision: row.try_get("rev")?,
            })
        })
        .fetch_optional(conn)
        .await
        .map_err(backend)
}

async fn verify_creation(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    agent: &Agent,
) -> Result<(), StoreError> {
    let first: i64 = query_scalar(
        "SELECT seq FROM journal WHERE session_id = ? AND agent_id = ? AND product_id = ? ORDER BY seq LIMIT 1",
    )
    .bind(target.session_id).bind(target.agent_id).bind(&agent.owner)
    .fetch_optional(&mut *conn).await.map_err(backend)?
    .ok_or(StoreError::InconsistentState)?;
    let fact = fact_at(conn, target, &agent.owner, first)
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

async fn active_lease(conn: &mut MySqlConnection, target: Target<'_>, product_id: &str) -> Result<bool, StoreError> {
    query_scalar(concat!(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ? AND agent_id = ? AND product_id = ? AND expires_at > ",
        comparison_now!(),
        ")"
    ))
    .bind(target.session_id)
    .bind(target.agent_id).bind(product_id)
    .fetch_one(conn)
    .await
    .map_err(backend)
}


pub(super) fn decode_fact(row: MySqlRow) -> Result<ArchiveFact, sqlx_core::error::Error> {
    Ok(ArchiveFact {
        session_id: row.try_get("session_id")?,
        agent_id: row.try_get("agent_id")?,
        seq: row.try_get("seq")?,
        kind: row.try_get("kind")?,
        run_id: row.try_get("run_id")?,
        step: row.try_get("step")?,
        source_key: row.try_get("source_key")?,
        occurred_at: row.try_get("occurred_at")?,
        format_version: row.try_get("format_version")?,
        content: row.try_get("content")?,
        content_digest: row.try_get("content_digest")?,
        call_id: row.try_get("call_id")?,
        commit_first_seq: row.try_get("commit_first_seq")?,
        commit_revision: row.try_get("commit_revision")?,
        delivery_digest: row.try_get("delivery_digest")?,
        imported: row.try_get("imported")?,
    })
}

fn verify_fact(fact: &ArchiveFact) -> Result<(), StoreError> {
    checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
    Ok(())
}

async fn fact_at(
    conn: &mut MySqlConnection,
    target: Target<'_>, product_id: &str,
    seq: i64,
) -> Result<Option<ArchiveFact>, StoreError> {
    query(select_facts!(
        "WHERE session_id = ? AND agent_id = ? AND product_id = ? AND seq = ?"
    ))
    .bind(target.session_id)
    .bind(target.agent_id).bind(product_id)
    .bind(seq)
    .try_map(decode_fact)
    .fetch_optional(conn)
    .await
    .map_err(backend)
}

async fn fact_by_source(
    conn: &mut MySqlConnection,
    target: Target<'_>, product_id: &str,
    key: &str,
) -> Result<Option<ArchiveFact>, StoreError> {
    query(select_facts!(concat!(
        "FORCE INDEX (journal_source_key) WHERE session_id = ? AND agent_id = ? AND product_id = ? AND ",
        journal_source_matches!(journal, "?")
    )))
    .bind(target.session_id)
    .bind(target.agent_id).bind(product_id)
    .bind(key)
    .bind(key)
    .try_map(decode_fact)
    .fetch_optional(conn)
    .await
    .map_err(backend)
}

async fn terminal_at(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    seq: i64,
) -> Result<bool, StoreError> {
    let Some(fact) = fact_at(conn, target, product_id, seq).await? else {
        return Ok(false);
    };
    verify_fact(&fact)?;
    Ok(fact.kind == "run.ended")
}

async fn inside_dead_zone(
    conn: &mut MySqlConnection,
    target: Target<'_>, product_id: &str,
    seq: i64,
) -> Result<bool, StoreError> {
    let markers = query(select_facts!(
        "WHERE session_id = ? AND agent_id = ? AND product_id = ?
         AND type = 'session.rewound' AND seq > ? ORDER BY seq"
    ))
    .bind(target.session_id)
    .bind(target.agent_id).bind(product_id)
    .bind(seq)
    .try_map(decode_fact)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    let mut covered = false;
    for marker in &markers {
        covered |= rewind_target(marker)? < seq;
    }
    Ok(covered)
}

async fn journal_head(conn: &mut MySqlConnection, target: Target<'_>, product_id: &str) -> Result<i64, StoreError> {
    query_scalar("SELECT COALESCE(MAX(seq), 0) FROM journal WHERE session_id = ? AND agent_id = ? AND product_id = ?")
        .bind(target.session_id)
        .bind(target.agent_id).bind(product_id)
        .fetch_one(conn)
        .await
        .map_err(backend)
}

async fn verified_prefix(
    conn: &mut MySqlConnection,
    target: Target<'_>, product_id: &str,
    through: i64,
) -> Result<Vec<ArchiveFact>, StoreError> {
    let rows = query(select_facts!(
        "WHERE session_id = ? AND agent_id = ? AND product_id = ? AND seq <= ? ORDER BY seq"
    ))
    .bind(target.session_id)
    .bind(target.agent_id).bind(product_id)
    .bind(through)
    .try_map(decode_fact)
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    for row in &rows {
        if row.seq <= 0 || !row.occurred_at.is_finite() || row.occurred_at < 0.0 {
            return Err(StoreError::InconsistentState);
        }
        verify_fact(row)?;
    }
    if rows.last().map(|fact| fact.seq) != Some(through) {
        return Err(StoreError::InconsistentState);
    }
    Ok(rows)
}

async fn insert_fact(conn: &mut MySqlConnection, product_id: &str, fact: &ArchiveFact) -> Result<(), StoreError> {
    if fact.kind == "run.started" {
        let run_id = fact.run_id.as_deref().ok_or(StoreError::InconsistentState)?;
        super::run::register_run_id(conn, product_id, &fact.session_id, run_id).await?;
    }
    let result = query(
        "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step, source_key, occurred_at,
              format_version, content, content_digest, call_id, commit_first_seq, commit_revision)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(product_id)
    .bind(&fact.session_id)
    .bind(&fact.agent_id)
    .bind(fact.seq)
    .bind(&fact.kind)
    .bind(fact.run_id.as_deref())
    .bind(fact.step)
    .bind(fact.source_key.as_deref())
    .bind(fact.occurred_at)
    .bind(fact.format_version)
    .bind(&fact.content)
    .bind(&fact.content_digest)
    .bind(fact.call_id.as_deref())
    .bind(fact.commit_first_seq)
    .bind(fact.commit_revision)
    .execute(conn)
    .await
    .map_err(backend)?;
    expect_one(result.rows_affected())
}

async fn install_projection(
    conn: &mut MySqlConnection,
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
        let inserted = query(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                 folded_through, journal_head, rev, agent_rev, inbox_rev) VALUES (?, ?, ?, 'created', 'idle', ?, ?, ?, ?, 0)",
        )
        .bind(target.session_id).bind(target.agent_id).bind(owner)
        .bind(head).bind(head).bind(revision).bind(revision)
        .execute(&mut *conn).await.map_err(backend)?;
        expect_one(inserted.rows_affected())?;
    } else {
        for sql in [
            "DELETE FROM view_context WHERE session_id = ? AND agent_id = ? AND product_id = ?",
            "DELETE FROM view_timeline WHERE session_id = ? AND agent_id = ? AND product_id = ?",
            "DELETE FROM view_input_result WHERE session_id = ? AND agent_id = ? AND product_id = ?",
            "DELETE FROM view_review_input WHERE session_id = ? AND agent_id = ? AND product_id = ?",
        ] {
            query(sql)
                .bind(target.session_id)
                .bind(target.agent_id)
                .bind(owner)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
        }
    }

    // Keep the inbox foreign key and its document revision in place. The fold
    // restores the source principal from the original configuration fact.
    let config = agent.config.as_ref().map(crate::store::journal::canonical_object);
    let inherited_subagents = agent.encode_inherited_subagents()?;
    let config_sources = agent.encode_config_sources();
    let reset_revision = (!new_agent).then_some(revision);
    let updated = query(
        "UPDATE view_agent SET status = 'idle', metadata = ?, folded_through = ?, rev = ?, agent_rev = ?,
             run_id = ?, step = ?, last_step_end_seq = ?, last_title = ?, started_at = ?, finished_at = ?,
             last_outcome = ?, last_reason = ?, last_completed = ?, config = ?, config_seq = ?,
             config_request_id = ?, config_occurred_at = ?, source_principal = ?,
             timeline_reset_rev = COALESCE(?, timeline_reset_rev), tool_sources = ?, inherited_subagents = ?,
             config_sources = ?, rewind_seq = ?,
             open_model_seq = NULL, open_model_outcome = NULL, open_tools = NULL, step_recovery = NULL, last_model_transport = NULL,
            context_used = NULL, context_archive_seq = 0, compaction_archives = ?
         WHERE session_id = ? AND agent_id = ? AND product_id = ? AND parent_agent_id IS NULL",
    )
    .bind(agent.metadata).bind(head).bind(revision).bind(revision)
    .bind(agent.run_id).bind(agent.step).bind(agent.last_step_end).bind(agent.title)
    .bind(agent.started).bind(agent.finished).bind(agent.outcome).bind(agent.reason).bind(agent.completed)
    .bind(config).bind(agent.config_seq).bind(agent.config_request_id).bind(agent.config_at).bind(agent.source)
    .bind(reset_revision).bind(agent.tool_sources.encode()?).bind(inherited_subagents)
    .bind(config_sources)
    .bind(agent.rewind_seq)
    .bind(agent.compaction_archives.encode()?)
    .bind(target.session_id).bind(target.agent_id).bind(owner)
    .execute(&mut *conn).await.map_err(backend)?;
    expect_one(updated.rows_affected())?;
    for entry in projection.context {
        let inserted = query(
            "INSERT INTO view_context (session_id, agent_id, seq, idx, entry_key, last_seq, state, message, product_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(entry.seq)
        .bind(entry.idx)
        .bind(entry.key.as_str())
        .bind(entry.last_seq)
        .bind(entry.state())
        .bind(entry.message.as_deref())
        .bind(owner)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
        expect_one(inserted.rows_affected())?;
    }
    super::tool_state::install(conn, owner, target.session_id, target.agent_id, &projection.tool_state, !new_agent).await?;
    let rev = unsigned(revision)?;
    // CF-30: each fact is projected with the mask of the step it belonged to,
    // frozen by the fold as it replayed the configuration in journal order.
    for (fact, mask) in projection.visible_facts.iter().zip(&projection.fact_masks) {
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
                rev,
                run_id: fact.run_id.as_deref(),
                step: fact.step.map(unsigned).transpose()?,
                kind: &fact.kind,
                content: &fact.content,
                occurred_at: fact.occurred_at,
            },
            mask.as_ref(),
        )
        .await?;
    }
    Ok(())
}

fn expect_one(affected: u64) -> Result<(), StoreError> {
    if affected == 1 {
        Ok(())
    } else {
        Err(StoreError::InconsistentState)
    }
}
