//! BP-01..11. PostgreSQL serializes process changes with the session transaction.

use std::collections::BTreeSet;

use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    LeaseToken, MessageAdmission, ReceiptVersions, RunWriteGuard, StoreError,
    admission::VerifiedProduct,
    background_process::{
        AbandonBackgroundProcesses, BACKGROUND_PROCESS_PAGE, BackgroundAbandonment,
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessIdentity, BackgroundProcessKey,
        BackgroundProcessOutcome, BackgroundProcessPage, BackgroundProcessRevision, BackgroundProcessSettlement,
        BackgroundProcessStart, BackgroundProcessStore, BackgroundSettlementOutcome,
    },
    internal_inbox::{BackgroundProcessOrigin, InboxOrigin},
    valid_identifier,
};

use super::{
    PostgresProvider,
    admission::with_product,
    database::query_error,
    internal_inbox,
    run::{ConfigRead, Target, lock_agent, require_valid_lease},
};

macro_rules! process_select {
    ($tail:literal) => {
        concat!(
            "SELECT b.session_id, b.agent_id, b.process_id, b.call_id, b.device_id, b.stable_device_id,
                    b.runtime_instance_id, b.workspace_id, b.note, b.command, b.cwd, b.registered_at, a.product_id
             FROM background_process b JOIN view_agent a USING (product_id, session_id, agent_id) ",
            $tail,
        )
    };
}

type IdentityRow = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    String,
);
type ProcessRow = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Vec<u8>,
    Option<String>,
    Option<String>,
    f64,
    String,
);

impl BackgroundProcessStore for PostgresProvider {
    async fn background_process(
        &self,
        key: &BackgroundProcessKey,
    ) -> Result<Option<BackgroundProcess>, StoreError> {
        if !key.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let key = key.clone();
        self.read(move |conn| Box::pin(async move { read_process(conn, &key).await }))
            .await
    }

    async fn background_process_config(
        &self,
        expected: &BackgroundProcessIdentity,
    ) -> Result<Option<BackgroundProcessConfig>, StoreError> {
        if !expected.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let expected = expected.clone();
        self.read(move |conn| {
            Box::pin(async move {
                let row = query_as(
                    "SELECT a.config_seq, a.config, a.product_id, a.source_principal,
                            p.product_auth_version, p.product_key_version
                     FROM background_process AS b
                     JOIN view_agent AS a USING (product_id, session_id, agent_id)
                     JOIN products AS p ON p.id = a.product_id
                     WHERE b.session_id = $1 AND b.agent_id = $2 AND b.process_id = $3
                       AND b.call_id = $4 AND b.device_id = $5
                       AND b.stable_device_id IS NOT DISTINCT FROM $6
                       AND b.runtime_instance_id IS NOT DISTINCT FROM $7
                       AND a.product_id = $8
                       AND a.creation_state = 'created' AND p.status = 'enabled'
                       AND a.config_seq > 0 AND a.config IS NOT NULL AND a.source_principal IS NOT NULL
                       AND NOT EXISTS (SELECT 1 FROM archive_block AS x
                                       WHERE x.session_id = b.session_id AND x.product_id = b.product_id)",
                )
                .bind(&expected.key.session_id)
                .bind(&expected.key.agent_id)
                .bind(&expected.key.process_id)
                .bind(&expected.call_id)
                .bind(&expected.device_id)
                .bind(expected.stable_device_id.as_deref())
                .bind(expected.runtime_instance_id.as_deref())
                .bind(&expected.key.product_id)
                .fetch_optional(conn)
                .await
                .map_err(query_error)?;
                BackgroundProcessConfig::verified(row)
            })
        })
        .await
    }

    async fn background_processes(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        limit: usize,
        after_process_id: Option<&str>,
    ) -> Result<BackgroundProcessPage, StoreError> {
        if !valid_identifier(product_id)
            || !valid_identifier(session_id)
            || !valid_identifier(agent_id)
            || !after_process_id.is_none_or(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let limit = limit.min(BACKGROUND_PROCESS_PAGE);
        if limit == 0 {
            return Ok(BackgroundProcessPage::default());
        }
        let (product, session, agent, after) = (
            product_id.to_owned(),
            session_id.to_owned(),
            agent_id.to_owned(),
            after_process_id.unwrap_or_default().to_owned(),
        );
        self.read(move |conn| {
            Box::pin(async move {
                let rows = query_as::<Postgres, ProcessRow>(process_select!(
                    "WHERE b.session_id = $1 AND b.agent_id = $2 AND b.process_id > $3 AND a.product_id = $5
                     ORDER BY process_id LIMIT $4"
                ))
                .bind(session)
                .bind(agent)
                .bind(after)
                .bind(limit as i64)
                .bind(product)
                .fetch_all(conn)
                .await
                .map_err(query_error)?;
                page(rows, limit)
            })
        })
        .await
    }

    async fn background_process_page(
        &self,
        limit: usize,
        after: Option<&BackgroundProcessKey>,
    ) -> Result<BackgroundProcessPage, StoreError> {
        if !after.is_none_or(BackgroundProcessKey::valid) {
            return Err(StoreError::InvalidIdentity);
        }
        let limit = limit.min(BACKGROUND_PROCESS_PAGE);
        if limit == 0 {
            return Ok(BackgroundProcessPage::default());
        }
        let after = after.cloned();
        self.read(move |conn| Box::pin(async move { scan_page(conn, limit, after.as_ref()).await }))
            .await
    }

    async fn abandon_background_processes(
        &self,
        request: AbandonBackgroundProcesses<'_>,
    ) -> Result<BackgroundAbandonment, StoreError> {
        let product = request.product.verify_shape()?;
        if !valid_identifier(request.session_id)
            || request.processes.is_empty()
            || request
                .processes
                .iter()
                .any(|(agent, process)| !valid_identifier(agent) || !valid_identifier(process))
        {
            return Err(StoreError::InvalidIdentity);
        }
        let session = request.session_id.to_owned();
        let processes: Vec<_> = request
            .processes
            .iter()
            .map(|&(agent, process)| (agent.to_owned(), process.to_owned()))
            .collect();
        self.write(Some(request.session_id), move |conn| {
            Box::pin(async move { abandon(conn, &session, &product, &processes).await })
        })
        .await
    }

    async fn abandon_background_process_exact(
        &self,
        expected: &BackgroundProcessIdentity,
        lease: &LeaseToken,
    ) -> Result<BackgroundAbandonment, StoreError> {
        if !expected.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let (identity, lease) = (expected.clone(), lease.clone());
        self.write(Some(&expected.key.session_id), move |conn| {
            Box::pin(async move { abandon_exact(conn, identity, &lease).await })
        })
        .await
    }

    async fn settle_background_process(
        &self,
        settlement: BackgroundProcessSettlement,
        guard: RunWriteGuard,
    ) -> Result<BackgroundSettlementOutcome, StoreError> {
        if !settlement.expected.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let session = settlement.expected.key.session_id.clone();
        self.write(Some(&session), move |conn| {
            Box::pin(async move {
                guard.check()?;
                settle(conn, &settlement).await
            })
        })
        .await
    }
}

/// The fresh `tool.ended` writer owns the transaction and its original lease.
/// Its projection assigns `processes_rev` from the same batch's revision.
pub(super) async fn register_background_process(
    conn: &mut PgConnection,
    start: &BackgroundProcessStart,
    start_seq: i64,
    occurred_at: f64,
    directory_rev: i64,
) -> Result<(), StoreError> {
    let identity = &start.identity;
    let key = &identity.key;
    query(
        "UPDATE view_process_directory SET registered = FALSE, rev = $5
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND process_id = $4 AND registered",
    )
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(directory_rev)
    .execute(&mut *conn)
    .await
    .map_err(query_error)?;
    query(
        "INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id, device_id,
            call_id, stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, log_path, start_seq,
            registered_at, registered, started_at, rev)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, TRUE, $16, $17)",
    )
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&identity.device_id)
    .bind(&identity.call_id)
    .bind(identity.stable_device_id.as_deref())
    .bind(identity.runtime_instance_id.as_deref())
    .bind(&start.workspace_id)
    .bind(start.note.as_bytes())
    .bind(&start.command)
    .bind(&start.cwd)
    .bind(start.log_path.as_deref().map(str::as_bytes))
    .bind(start_seq)
    .bind(occurred_at)
    .bind(start.started_at)
    .bind(directory_rev)
    .execute(&mut *conn)
    .await
    .map_err(query_error)?;
    query(
        "INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
            stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, registered_at, product_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
         ON CONFLICT (product_id, session_id, agent_id, process_id) DO UPDATE SET
            call_id = excluded.call_id, device_id = excluded.device_id,
            stable_device_id = excluded.stable_device_id,
            runtime_instance_id = excluded.runtime_instance_id,
            workspace_id = excluded.workspace_id, note = excluded.note,
            command = excluded.command, cwd = excluded.cwd,
            registered_at = excluded.registered_at",
    )
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&identity.call_id)
    .bind(&identity.device_id)
    .bind(identity.stable_device_id.as_deref())
    .bind(identity.runtime_instance_id.as_deref())
    .bind(&start.workspace_id)
    .bind(start.note.as_bytes())
    .bind(&start.command)
    .bind(&start.cwd)
    .bind(occurred_at)
    .bind(&key.product_id)
    .execute(conn)
    .await
    .map_err(query_error)?;
    Ok(())
}

pub(super) async fn advance_process_directory(
    conn: &mut PgConnection,
    product_id: &str,
    session_id: &str,
) -> Result<i64, StoreError> {
    query_scalar(
        "UPDATE view_agent SET process_directory_rev = process_directory_rev + 1
         WHERE product_id = $1 AND session_id = $2 AND parent_agent_id IS NULL
           AND creation_state = 'created' AND process_directory_rev < 9223372036854775807
         RETURNING process_directory_rev",
    )
    .bind(product_id)
    .bind(session_id)
    .fetch_optional(conn)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::InconsistentState)
}

async fn close_directory_entry(
    conn: &mut PgConnection,
    identity: &BackgroundProcessIdentity,
    rev: i64,
    origin: Option<&BackgroundProcessOrigin>,
) -> Result<(), StoreError> {
    let key = &identity.key;
    let outcome = origin.map(|origin| match origin.outcome {
        BackgroundProcessOutcome::Completed => "completed",
        BackgroundProcessOutcome::Failed => "failed",
        BackgroundProcessOutcome::Stopped => "stopped",
        BackgroundProcessOutcome::Lost => "lost",
    });
    let closed = query(
        "UPDATE view_process_directory
         SET registered = FALSE, rev = $7, outcome = $8, started_at = COALESCE($9, started_at),
             finished_at = $10, duration_ms = $11
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND process_id = $4
           AND device_id = $5 AND call_id = $6 AND registered
           AND stable_device_id IS NOT DISTINCT FROM $12
           AND runtime_instance_id IS NOT DISTINCT FROM $13",
    )
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&identity.device_id)
    .bind(&identity.call_id)
    .bind(rev)
    .bind(outcome)
    .bind(origin.and_then(|value| value.started_at))
    .bind(origin.and_then(|value| value.finished_at))
    .bind(origin.and_then(|value| value.duration_ms))
    .bind(identity.stable_device_id.as_deref())
    .bind(identity.runtime_instance_id.as_deref())
    .execute(conn)
    .await
    .map_err(query_error)?;
    if closed.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn read_process(
    conn: &mut PgConnection,
    key: &BackgroundProcessKey,
) -> Result<Option<BackgroundProcess>, StoreError> {
    query_as::<Postgres, ProcessRow>(process_select!(
        "WHERE b.session_id = $1 AND b.agent_id = $2 AND b.process_id = $3 AND a.product_id = $4"
    ))
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&key.product_id)
    .fetch_optional(conn)
    .await
    .map_err(query_error)?
    .map(process)
    .transpose()
}

async fn scan_page(
    conn: &mut PgConnection,
    limit: usize,
    after: Option<&BackgroundProcessKey>,
) -> Result<BackgroundProcessPage, StoreError> {
    let rows = match after {
        Some(key) => {
            query_as::<Postgres, ProcessRow>(process_select!(
                "WHERE (b.product_id, b.session_id, b.agent_id, b.process_id) > ($1, $2, $3, $4)
                 ORDER BY b.product_id, b.session_id, b.agent_id, b.process_id LIMIT $5"
            ))
            .bind(&key.product_id)
            .bind(&key.session_id)
            .bind(&key.agent_id)
            .bind(&key.process_id)
            .bind(limit as i64)
            .fetch_all(conn)
            .await
        }
        None => {
            query_as::<Postgres, ProcessRow>(process_select!(
                "ORDER BY b.product_id, b.session_id, b.agent_id, b.process_id LIMIT $1"
            ))
            .bind(limit as i64)
            .fetch_all(conn)
            .await
        }
    }
    .map_err(query_error)?;
    page(rows, limit)
}

fn page(rows: Vec<ProcessRow>, limit: usize) -> Result<BackgroundProcessPage, StoreError> {
    let processes = rows.into_iter().map(process).collect::<Result<_, _>>()?;
    Ok(BackgroundProcessPage::new(processes, limit))
}

fn process(row: ProcessRow) -> Result<BackgroundProcess, StoreError> {
    let (session, agent, id, call, device, stable, runtime, workspace_id, note, command, cwd, registered_at, product_id) =
        row;
    Ok(BackgroundProcess {
        identity: identity((session, agent, id, call, device, stable, runtime, product_id)),
        workspace_id,
        note: String::from_utf8(note).map_err(|_| StoreError::InconsistentState)?,
        command: command.unwrap_or_default(),
        cwd: cwd.unwrap_or_default(),
        registered_at,
    })
}

fn identity(row: IdentityRow) -> BackgroundProcessIdentity {
    let (
        session_id,
        agent_id,
        process_id,
        call_id,
        device_id,
        stable_device_id,
        runtime_instance_id,
        product_id,
    ) = row;
    BackgroundProcessIdentity {
        key: BackgroundProcessKey {
            product_id,
            session_id,
            agent_id,
            process_id,
        },
        call_id,
        device_id,
        stable_device_id,
        runtime_instance_id,
    }
}

async fn settle(
    conn: &mut PgConnection,
    settlement: &BackgroundProcessSettlement,
) -> Result<BackgroundSettlementOutcome, StoreError> {
    let Some(registered) = read_process(conn, &settlement.expected.key).await? else {
        return Ok(BackgroundSettlementOutcome::Ignored);
    };
    let Some(message) = settlement.notice(&registered)? else {
        return Ok(BackgroundSettlementOutcome::Ignored);
    };
    let target = target(&registered.identity.key);
    let product_id = &registered.identity.key.product_id;
    let receipt = internal_inbox::put_for_product(conn, target, product_id, &message).await?;
    if !matches!(receipt.admission, MessageAdmission::Delivered(_)) {
        return Err(StoreError::InconsistentState);
    }
    let projection = receipt.projection.ok_or(StoreError::InconsistentState)?;
    let updated = query(
        "UPDATE view_agent SET processes_rev = $3
         WHERE session_id = $1 AND agent_id = $2 AND rev = $3 AND processes_rev < $3 AND product_id = $4",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(projection.committed)
    .bind(product_id)
    .execute(&mut *conn)
    .await
    .map_err(query_error)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    delete_exact(conn, &registered.identity).await?;
    let InboxOrigin::BackgroundProcess(origin) = message.origin() else {
        return Err(StoreError::InconsistentState);
    };
    let directory_rev = advance_process_directory(conn, product_id, target.session_id).await?;
    close_directory_entry(conn, &registered.identity, directory_rev, Some(origin)).await?;
    Ok(BackgroundSettlementOutcome::Settled {
        product_id: receipt.product_id,
        admission: receipt.admission,
        projection,
        directory_revision: directory_rev,
        wake: if message.wake() { receipt.wake } else { None },
    })
}

async fn delete_exact(
    conn: &mut PgConnection,
    original: &BackgroundProcessIdentity,
) -> Result<(), StoreError> {
    let key = &original.key;
    let result = query(
        "DELETE FROM background_process
         WHERE session_id = $1 AND agent_id = $2 AND process_id = $3 AND call_id = $4
           AND device_id = $5 AND stable_device_id IS NOT DISTINCT FROM $6
           AND runtime_instance_id IS NOT DISTINCT FROM $7 AND product_id = $8",
    )
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&original.call_id)
    .bind(&original.device_id)
    .bind(original.stable_device_id.as_deref())
    .bind(original.runtime_instance_id.as_deref())
    .bind(&key.product_id)
    .execute(conn)
    .await
    .map_err(query_error)?;
    if result.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

const AUTHORIZE: &str = with_product!(
    " SELECT allowed, EXISTS (
         SELECT 1 FROM view_agent WHERE session_id = $5 AND parent_agent_id IS NULL
           AND product_id = $1 AND creation_state = 'created'
     ), EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = $1) FROM auth"
);

async fn abandon(
    conn: &mut PgConnection,
    session: &str,
    product: &VerifiedProduct,
    processes: &[(String, String)],
) -> Result<BackgroundAbandonment, StoreError> {
    let (verified, owned, archived): (bool, bool, bool) = query_as(AUTHORIZE)
        .bind(&product.id)
        .bind(product.auth_version)
        .bind(product.key_version)
        .bind(product.expires_at)
        .bind(session)
        .fetch_one(&mut *conn)
        .await
        .map_err(query_error)?;
    if !verified {
        return Err(StoreError::UnverifiedProduct);
    }
    if !owned {
        return Err(StoreError::AgentNotFound);
    }
    if archived {
        return Err(StoreError::SessionArchived);
    }
    let mut removed = Vec::new();
    for (agent, process) in processes {
        let row: Option<IdentityRow> = query_as(
            "DELETE FROM background_process b USING view_agent a
             WHERE b.session_id = $1 AND b.agent_id = $2 AND b.process_id = $3
               AND a.session_id = b.session_id AND a.agent_id = b.agent_id
               AND a.product_id = $4 AND b.product_id = $4
             RETURNING b.session_id, b.agent_id, b.process_id, b.call_id, b.device_id,
                       b.stable_device_id, b.runtime_instance_id, a.product_id",
        )
        .bind(session)
        .bind(agent)
        .bind(process)
        .bind(&product.id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(query_error)?;
        removed.extend(row.map(identity));
    }
    let directory_revision = if removed.is_empty() {
        None
    } else {
        let directory_rev = advance_process_directory(conn, &product.id, session).await?;
        for identity in &removed {
            close_directory_entry(conn, identity, directory_rev, None).await?;
        }
        Some(directory_rev)
    };
    let agents: BTreeSet<_> = removed
        .iter()
        .map(|row| row.key.agent_id.as_str())
        .collect();
    let mut projections = Vec::with_capacity(agents.len());
    for agent_id in agents {
        projections.push(
            bump_processes(
                conn,
                Target {
                    session_id: session,
                    agent_id,
                },
                &product.id,
            )
            .await?,
        );
    }
    Ok(BackgroundAbandonment {
        removed,
        projections,
        directory_revision,
    })
}

async fn abandon_exact(
    conn: &mut PgConnection,
    expected: BackgroundProcessIdentity,
    lease: &LeaseToken,
) -> Result<BackgroundAbandonment, StoreError> {
    let key = &expected.key;
    if !read_process(conn, key)
        .await?
        .is_some_and(|row| row.identity == expected)
    {
        return Ok(BackgroundAbandonment::default());
    }
    let target = target(key);
    let agent = lock_agent(conn, target, lease, ConfigRead::Never).await?;
    if agent.product_id != key.product_id {
        return Err(StoreError::Forbidden);
    }
    delete_exact(conn, &expected).await?;
    let directory_rev = advance_process_directory(conn, &key.product_id, &key.session_id).await?;
    close_directory_entry(conn, &expected, directory_rev, None).await?;
    let projection = bump_processes(conn, target, &key.product_id).await?;
    require_valid_lease(conn, target, lease).await?;
    Ok(BackgroundAbandonment {
        directory_revision: Some(directory_rev),
        removed: vec![expected],
        projections: vec![projection],
    })
}

async fn bump_processes(
    conn: &mut PgConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<BackgroundProcessRevision, StoreError> {
    let (previous, committed): (i64, i64) = query_as(
        "WITH previous AS MATERIALIZED (
             SELECT rev FROM view_agent WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 FOR NO KEY UPDATE
         ), projected AS (
             UPDATE view_agent AS a SET rev = p.rev + 1, processes_rev = p.rev + 1
             FROM previous AS p WHERE a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3
               AND p.rev >= 0 AND p.rev < 9223372036854775807
             RETURNING a.rev
         ) SELECT previous.rev, projected.rev FROM previous CROSS JOIN projected",
    )
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(product_id)
    .fetch_optional(conn)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::InconsistentState)?;
    Ok(BackgroundProcessRevision {
        agent_id: target.agent_id.to_owned(),
        versions: ReceiptVersions::new(previous, committed)?,
    })
}

fn target(key: &BackgroundProcessKey) -> Target<'_> {
    Target {
        session_id: &key.session_id,
        agent_id: &key.agent_id,
    }
}

/// The archive caller removes the live views in the same commit.
pub(super) async fn abandon_session_processes(
    conn: &mut PgConnection,
    product_id: &str,
    session_id: &str,
) -> Result<Vec<BackgroundProcessIdentity>, StoreError> {
    let removed = query_as::<Postgres, IdentityRow>(
        "DELETE FROM background_process b
         WHERE b.session_id = $1 AND b.product_id = $2
         RETURNING b.session_id, b.agent_id, b.process_id, b.call_id, b.device_id,
                   b.stable_device_id, b.runtime_instance_id, b.product_id",
    )
    .bind(session_id)
    .bind(product_id)
    .fetch_all(conn)
    .await
    .map_err(query_error)?;
    Ok(removed.into_iter().map(identity).collect())
}
