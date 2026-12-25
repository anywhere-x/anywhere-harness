//! BP-01..11. MySQL serializes process changes with the session transaction.

use std::collections::BTreeSet;

use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    LeaseToken, MessageAdmission, ReceiptVersions, RunWriteGuard, StoreError,
    admission::VerifiedProduct,
    background_process::{
        AbandonBackgroundProcesses, BACKGROUND_PROCESS_PAGE, BackgroundAbandonment,
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessIdentity, BackgroundProcessKey,
        BackgroundProcessPage, BackgroundProcessRevision, BackgroundProcessSettlement,
        BackgroundProcessStart, BackgroundProcessStore, BackgroundSettlementOutcome,
    },
    internal_inbox::{BackgroundProcessOrigin, InboxOrigin},
    valid_identifier,
};

use super::{
    MysqlProvider,
    admission::product_predicate,
    database::{WriteStage, backend},
    internal_inbox,
    lease::{lock_current, require_product_current},
    run_state::Target,
};

// Set the result collation for SQLx text decoding. Predicates and ordering
// still use the stored columns' binary, no-padding collation.
macro_rules! process_id_matches {
    ($column:literal) => {
        concat!($column, "process_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256)) AND ", $column, "process_id = ?")
    };
}

macro_rules! process_select {
    ($tail:literal) => {
        concat!(
            "SELECT b.session_id COLLATE utf8mb4_0900_ai_ci, b.agent_id COLLATE utf8mb4_0900_ai_ci,
                    process_id COLLATE utf8mb4_0900_ai_ci, call_id COLLATE utf8mb4_0900_ai_ci,
                    device_id COLLATE utf8mb4_0900_ai_ci, stable_device_id COLLATE utf8mb4_0900_ai_ci,
                    runtime_instance_id COLLATE utf8mb4_0900_ai_ci, workspace_id COLLATE utf8mb4_0900_ai_ci,
                    note COLLATE utf8mb4_0900_ai_ci, command COLLATE utf8mb4_0900_ai_ci,
                    cwd COLLATE utf8mb4_0900_ai_ci, registered_at, b.product_id COLLATE utf8mb4_0900_ai_ci
             FROM background_process b ",
            $tail,
        )
    };
}

type ProcessRow = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    f64,
    String,
);

impl BackgroundProcessStore for MysqlProvider {
    async fn background_process(
        &self,
        key: &BackgroundProcessKey,
    ) -> Result<Option<BackgroundProcess>, StoreError> {
        if !key.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let process = read_process(&mut conn, key).await?;
            conn.finish_autocommit_read().await?;
            Ok(process)
        })
        .await
    }

    async fn background_process_config(
        &self,
        expected: &BackgroundProcessIdentity,
    ) -> Result<Option<BackgroundProcessConfig>, StoreError> {
        if !expected.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let row = query_as(concat!(
                "SELECT a.config_seq, a.config, a.product_id COLLATE utf8mb4_0900_ai_ci,
                        a.source_principal, p.product_auth_version, p.product_key_version
                 FROM background_process AS b
                 JOIN view_agent AS a USING (product_id, session_id, agent_id)
                 JOIN products AS p ON p.id = a.product_id
                 WHERE b.product_id = ? AND b.session_id = ? AND b.agent_id = ? AND ",
                process_id_matches!("b."),
                " AND b.call_id = ? AND b.device_id = ?
                   AND b.stable_device_id <=> ? AND b.runtime_instance_id <=> ?
                   AND a.creation_state = 'created' AND p.status = 'enabled'
                   AND a.config_seq > 0 AND a.config IS NOT NULL AND a.source_principal IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM archive_block AS x
                                   WHERE x.product_id = b.product_id AND x.session_id = b.session_id)",
            ))
            .bind(&expected.key.product_id)
            .bind(&expected.key.session_id)
            .bind(&expected.key.agent_id)
            .bind(&expected.key.process_id)
            .bind(&expected.key.process_id)
            .bind(&expected.call_id)
            .bind(&expected.device_id)
            .bind(expected.stable_device_id.as_deref())
            .bind(expected.runtime_instance_id.as_deref())
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend)?;
            conn.finish_autocommit_read().await?;
            BackgroundProcessConfig::verified(row)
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
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let rows: Vec<ProcessRow> = query_as(process_select!(
                "WHERE b.product_id = ? AND b.session_id = ? AND b.agent_id = ? AND b.process_id > ?
                 ORDER BY process_id LIMIT ?"
            ))
            .bind(product_id)
            .bind(session_id)
            .bind(agent_id)
            .bind(after_process_id.unwrap_or_default())
            .bind(limit as i64)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?;
            conn.finish_autocommit_read().await?;
            Ok(page(rows, limit))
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
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let batch = scan_page(&mut conn, limit, after).await?;
            conn.finish_autocommit_read().await?;
            Ok(batch)
        })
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
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.begin_locked(request.session_id).await?;
                let outcome =
                    abandon(&mut conn, request.session_id, &product, request.processes).await?;
                stage.commit(conn, !outcome.removed.is_empty()).await?;
                Ok(outcome)
            })
            .await;
        stage.classify(result)
    }

    async fn abandon_background_process_exact(
        &self,
        expected: &BackgroundProcessIdentity,
        lease: &LeaseToken,
    ) -> Result<BackgroundAbandonment, StoreError> {
        if !expected.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.begin_locked(&expected.key.session_id).await?;
                let outcome = abandon_exact(&mut conn, expected, lease).await?;
                stage.commit(conn, !outcome.removed.is_empty()).await?;
                Ok(outcome)
            })
            .await;
        stage.classify(result)
    }

    async fn settle_background_process(
        &self,
        settlement: BackgroundProcessSettlement,
        guard: RunWriteGuard,
    ) -> Result<BackgroundSettlementOutcome, StoreError> {
        if !settlement.expected.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self
                    .begin_locked(&settlement.expected.key.session_id)
                    .await?;
                guard.check()?;
                let outcome = settle(&mut conn, &settlement).await?;
                stage
                    .commit(
                        conn,
                        matches!(outcome, BackgroundSettlementOutcome::Settled { .. }),
                    )
                    .await?;
                Ok(outcome)
            })
            .await;
        stage.classify(result)
    }
}

/// The fresh `tool.ended` writer owns the transaction and its original lease.
/// Its projection assigns `processes_rev` from the same batch's revision.
pub(super) async fn register_background_process(
    conn: &mut MySqlConnection,
    start: &BackgroundProcessStart,
    start_seq: i64,
    occurred_at: f64,
    directory_rev: i64,
) -> Result<(), StoreError> {
    let identity = &start.identity;
    let key = &identity.key;
    query(
        "UPDATE view_process_directory FORCE INDEX (view_process_directory_registered)
         SET registered = FALSE, rev = ?
         WHERE product_id = ? AND session_id = ? AND agent_id = ?
           AND registered_process_digest = UNHEX(SHA2(CAST(? AS BINARY), 256)) AND process_id = ?",
    )
    .bind(directory_rev)
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&key.process_id)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    query(
        "INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id, device_id,
            call_id, stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, log_path,
            start_seq, registered_at, registered, started_at, rev)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE, ?, ?)",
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
    .bind(&start.note)
    .bind(&start.command)
    .bind(&start.cwd)
    .bind(&start.log_path)
    .bind(start_seq)
    .bind(occurred_at)
    .bind(start.started_at)
    .bind(directory_rev)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    query(
        "INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id,
            stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, registered_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) AS incoming
         ON DUPLICATE KEY UPDATE call_id = incoming.call_id, device_id = incoming.device_id,
            stable_device_id = incoming.stable_device_id,
            runtime_instance_id = incoming.runtime_instance_id,
            workspace_id = incoming.workspace_id,
            note = IF(background_process.process_id = incoming.process_id, incoming.note, NULL),
            command = incoming.command,
            cwd = incoming.cwd,
            registered_at = incoming.registered_at",
    )
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&identity.call_id)
    .bind(&identity.device_id)
    .bind(identity.stable_device_id.as_deref())
    .bind(identity.runtime_instance_id.as_deref())
    .bind(&start.workspace_id)
    .bind(&start.note)
    .bind(&start.command)
    .bind(&start.cwd)
    .bind(occurred_at)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

pub(super) async fn advance_process_directory(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
) -> Result<i64, StoreError> {
    let updated = query(
        "UPDATE view_agent SET process_directory_rev = process_directory_rev + 1
         WHERE product_id = ? AND main_session_id = ? AND creation_state = 'created'
           AND process_directory_rev < 9223372036854775807",
    )
    .bind(product_id)
    .bind(session_id)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    query_scalar(
        "SELECT process_directory_rev FROM view_agent WHERE product_id = ? AND main_session_id = ?",
    )
    .bind(product_id)
    .bind(session_id)
    .fetch_one(conn)
    .await
    .map_err(backend)
}

async fn close_directory_entry(
    conn: &mut MySqlConnection,
    identity: &BackgroundProcessIdentity,
    rev: i64,
    origin: Option<&BackgroundProcessOrigin>,
) -> Result<(), StoreError> {
    let key = &identity.key;
    let outcome = origin.map(|origin| origin.outcome.as_str());
    let updated = query(
        "UPDATE view_process_directory FORCE INDEX (view_process_directory_registered)
         SET registered = FALSE, rev = ?, outcome = ?, started_at = COALESCE(?, started_at),
             finished_at = ?, duration_ms = ?
         WHERE product_id = ? AND session_id = ? AND agent_id = ?
           AND registered_process_digest = UNHEX(SHA2(CAST(? AS BINARY), 256)) AND process_id = ?
           AND device_id = ? AND call_id = ?",
    )
    .bind(rev)
    .bind(outcome)
    .bind(origin.and_then(|value| value.started_at))
    .bind(origin.and_then(|value| value.finished_at))
    .bind(origin.and_then(|value| value.duration_ms))
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&key.process_id)
    .bind(&identity.device_id)
    .bind(&identity.call_id)
    .execute(conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn read_process(
    conn: &mut MySqlConnection,
    key: &BackgroundProcessKey,
) -> Result<Option<BackgroundProcess>, StoreError> {
    let row: Option<ProcessRow> = query_as(concat!(
        process_select!("WHERE b.product_id = ? AND b.session_id = ? AND b.agent_id = ? AND "),
        process_id_matches!("b.")
    ))
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&key.process_id)
    .fetch_optional(conn)
    .await
    .map_err(backend)?;
    Ok(row.map(process))
}

async fn scan_page(
    conn: &mut MySqlConnection,
    limit: usize,
    after: Option<&BackgroundProcessKey>,
) -> Result<BackgroundProcessPage, StoreError> {
    // MySQL can seek the composite index ranges of this expanded comparison.
    let rows = match after {
        Some(key) => {
            query_as(process_select!(
                "WHERE b.product_id > ?
                    OR (b.product_id = ? AND b.session_id > ?)
                    OR (b.product_id = ? AND b.session_id = ? AND b.agent_id > ?)
                    OR (b.product_id = ? AND b.session_id = ? AND b.agent_id = ? AND b.process_id > ?)
                 ORDER BY b.product_id, b.session_id, b.agent_id, b.process_id LIMIT ?"
            ))
            .bind(&key.product_id)
            .bind(&key.product_id)
            .bind(&key.session_id)
            .bind(&key.product_id)
            .bind(&key.session_id)
            .bind(&key.agent_id)
            .bind(&key.product_id)
            .bind(&key.session_id)
            .bind(&key.agent_id)
            .bind(&key.process_id)
            .bind(limit as i64)
            .fetch_all(conn)
            .await
        }
        None => {
            query_as(process_select!(
                "ORDER BY b.product_id, b.session_id, b.agent_id, b.process_id LIMIT ?"
            ))
            .bind(limit as i64)
            .fetch_all(conn)
            .await
        }
    }
    .map_err(backend)?;
    Ok(page(rows, limit))
}

fn page(rows: Vec<ProcessRow>, limit: usize) -> BackgroundProcessPage {
    BackgroundProcessPage::new(rows.into_iter().map(process).collect(), limit)
}

fn process(row: ProcessRow) -> BackgroundProcess {
    let (
        session_id,
        agent_id,
        process_id,
        call_id,
        device_id,
        stable_device_id,
        runtime_instance_id,
        workspace_id,
        note,
        command,
        cwd,
        registered_at,
        product_id,
    ) = row;
    BackgroundProcess {
        identity: BackgroundProcessIdentity {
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
        },
        workspace_id,
        note,
        command: command.unwrap_or_default(),
        cwd: cwd.unwrap_or_default(),
        registered_at,
    }
}

async fn settle(
    conn: &mut MySqlConnection,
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
        "UPDATE view_agent SET processes_rev = ?
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND rev = ? AND processes_rev < ?",
    )
    .bind(projection.committed)
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(projection.committed)
    .bind(projection.committed)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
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
    conn: &mut MySqlConnection,
    original: &BackgroundProcessIdentity,
) -> Result<(), StoreError> {
    let key = &original.key;
    let deleted = query(concat!(
        "DELETE FROM background_process
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND ",
        process_id_matches!(""),
        " AND call_id = ? AND device_id = ? AND stable_device_id <=> ? AND runtime_instance_id <=> ?",
    ))
    .bind(&key.product_id)
    .bind(&key.session_id)
    .bind(&key.agent_id)
    .bind(&key.process_id)
    .bind(&key.process_id)
    .bind(&original.call_id)
    .bind(&original.device_id)
    .bind(original.stable_device_id.as_deref())
    .bind(original.runtime_instance_id.as_deref())
    .execute(conn)
    .await
    .map_err(backend)?;
    if deleted.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn authorize(
    conn: &mut MySqlConnection,
    session: &str,
    product: &VerifiedProduct,
) -> Result<(), StoreError> {
    let allowed: Option<i64> = query_scalar(concat!(
        "SELECT CAST(1 AS SIGNED) FROM products AS p",
        product_predicate!(),
        " FOR SHARE OF p NOWAIT",
    ))
    .bind(&product.id)
    .bind(product.auth_version)
    .bind(product.key_version)
    .bind(product.expires_at)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    if allowed.is_none() {
        return Err(StoreError::UnverifiedProduct);
    }
    let owned: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM view_agent WHERE main_session_id = ?
            AND product_id = ? AND creation_state = 'created')",
    )
    .bind(session)
    .bind(&product.id)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if !owned {
        return Err(StoreError::AgentNotFound);
    }
    internal_inbox::require_product_unarchived(conn, &product.id, session).await
}

async fn abandon(
    conn: &mut MySqlConnection,
    session: &str,
    product: &VerifiedProduct,
    processes: &[(&str, &str)],
) -> Result<BackgroundAbandonment, StoreError> {
    authorize(conn, session, product).await?;
    let mut removed = Vec::new();
    for &(agent, process) in processes {
        let key = BackgroundProcessKey {
            product_id: product.id.clone(),
            session_id: session.to_owned(),
            agent_id: agent.to_owned(),
            process_id: process.to_owned(),
        };
        if let Some(row) = read_process(conn, &key).await? {
            delete_exact(conn, &row.identity).await?;
            removed.push(row.identity);
        }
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
    conn: &mut MySqlConnection,
    expected: &BackgroundProcessIdentity,
    lease: &LeaseToken,
) -> Result<BackgroundAbandonment, StoreError> {
    let key = &expected.key;
    if !read_process(conn, key)
        .await?
        .is_some_and(|row| row.identity == *expected)
    {
        return Ok(BackgroundAbandonment::default());
    }
    internal_inbox::require_product_unarchived(conn, &key.product_id, &key.session_id).await?;
    lock_current(conn, &key.session_id, &key.agent_id, lease).await?;
    require_product_current(conn, &key.product_id, &key.session_id, &key.agent_id, lease).await?;
    delete_exact(conn, expected).await?;
    let directory_rev = advance_process_directory(conn, &key.product_id, &key.session_id).await?;
    close_directory_entry(conn, expected, directory_rev, None).await?;
    let projection = bump_processes(conn, target(key), &key.product_id).await?;
    require_product_current(conn, &key.product_id, &key.session_id, &key.agent_id, lease).await?;
    Ok(BackgroundAbandonment {
        directory_revision: Some(directory_rev),
        removed: vec![expected.clone()],
        projections: vec![projection],
    })
}

async fn bump_processes(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
) -> Result<BackgroundProcessRevision, StoreError> {
    let previous: i64 = query_scalar(
        "SELECT rev FROM view_agent WHERE product_id = ? AND session_id = ? AND agent_id = ? FOR UPDATE",
    )
            .bind(product_id)
            .bind(target.session_id)
            .bind(target.agent_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend)?
            .ok_or(StoreError::InconsistentState)?;
    let committed = previous
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    let versions = ReceiptVersions::new(previous, committed)?;
    let updated = query(
        "UPDATE view_agent SET rev = ?, processes_rev = ?
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND rev = ?",
    )
    .bind(committed)
    .bind(committed)
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(previous)
    .execute(conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(BackgroundProcessRevision {
        agent_id: target.agent_id.to_owned(),
        versions,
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
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
) -> Result<Vec<BackgroundProcessIdentity>, StoreError> {
    // MySQL has no DELETE RETURNING. Lock the product and session range on
    // the archive transaction's connection before deleting that same range.
    type IdentityRow = (String, String, String, String, String, Option<String>, Option<String>, String);
    let rows = query_as::<_, IdentityRow>(
        "SELECT b.session_id COLLATE utf8mb4_0900_ai_ci, b.agent_id COLLATE utf8mb4_0900_ai_ci,
                process_id COLLATE utf8mb4_0900_ai_ci, call_id COLLATE utf8mb4_0900_ai_ci,
                device_id COLLATE utf8mb4_0900_ai_ci, stable_device_id COLLATE utf8mb4_0900_ai_ci,
                runtime_instance_id COLLATE utf8mb4_0900_ai_ci, b.product_id COLLATE utf8mb4_0900_ai_ci
         FROM background_process b WHERE b.product_id = ? AND b.session_id = ?
         ORDER BY b.agent_id, b.process_id FOR UPDATE",
    )
    .bind(product_id)
    .bind(session_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    let deleted = query("DELETE FROM background_process WHERE product_id = ? AND session_id = ?")
        .bind(product_id)
        .bind(session_id)
        .execute(conn)
        .await
        .map_err(backend)?;
    if usize::try_from(deleted.rows_affected()).ok() != Some(rows.len()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(rows
        .into_iter()
        .map(|(session_id, agent_id, process_id, call_id, device_id, stable_device_id, runtime_instance_id, product_id)| {
            BackgroundProcessIdentity {
                key: BackgroundProcessKey { product_id, session_id, agent_id, process_id },
                call_id,
                device_id,
                stable_device_id,
                runtime_instance_id,
            }
        })
        .collect())
}
