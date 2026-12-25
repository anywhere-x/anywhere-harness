//! BP-01..11. SQLite's immediate write transaction is the session write fence.

use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};

use crate::store::{
    LeaseToken, MessageAdmission, ProductSource, ReceiptVersions, RunWriteGuard,
    StoreError,
    background_process::{
        AbandonBackgroundProcesses, BACKGROUND_PROCESS_PAGE, BackgroundAbandonment,
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessIdentity, BackgroundProcessKey,
        BackgroundProcessOutcome, BackgroundProcessPage, BackgroundProcessRevision, BackgroundProcessSettlement,
        BackgroundProcessStart, BackgroundProcessStore, BackgroundSettlementOutcome,
    },
    internal_inbox::{BackgroundProcessOrigin, InboxOrigin},
    valid_identifier,
};

use super::{SqliteProvider, SqliteStore, internal_inbox, run::Target};

macro_rules! process_select {
    ($tail:literal) => {
        concat!(
            "SELECT product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id,
                    runtime_instance_id, workspace_id, note, command, cwd, registered_at
             FROM background_process ",
            $tail,
        )
    };
}

impl BackgroundProcessStore for SqliteProvider {
    async fn background_process(
        &self,
        key: &BackgroundProcessKey,
    ) -> Result<Option<BackgroundProcess>, StoreError> {
        if !key.valid() {
            return Err(StoreError::InvalidIdentity);
        }
        let key = key.clone();
        let permit = self.observations.reserve()?;
        self.observations
            .run(permit, move |store| read_process(store.connection()?, &key))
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
        let permit = self.observations.reserve()?;
        self.observations
            .run(permit, move |store| {
                let row = store.connection()?.query_row(
                    "SELECT a.config_seq, a.config, a.product_id, a.source_principal,
                            p.product_auth_version, p.product_key_version
                     FROM background_process AS b
                     JOIN view_agent AS a USING (product_id, session_id, agent_id)
                     JOIN products AS p ON p.id = a.product_id
                     WHERE b.product_id = ?1 AND b.session_id = ?2 AND b.agent_id = ?3 AND b.process_id = ?4
                       AND b.call_id = ?5 AND b.device_id = ?6
                       AND b.stable_device_id IS ?7 AND b.runtime_instance_id IS ?8
                       AND a.creation_state = 'created' AND p.status = 'enabled'
                       AND a.config_seq > 0 AND a.config IS NOT NULL AND a.source_principal IS NOT NULL
                       AND NOT EXISTS (SELECT 1 FROM archive_block AS x WHERE x.session_id = b.session_id AND x.product_id = a.product_id)",
                    params![expected.key.product_id, expected.key.session_id, expected.key.agent_id, expected.key.process_id,
                        expected.call_id, expected.device_id, expected.stable_device_id,
                        expected.runtime_instance_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
                ).optional()?;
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
        let (product, session, agent, after) = (
            product_id.to_owned(),
            session_id.to_owned(),
            agent_id.to_owned(),
            after_process_id.unwrap_or_default().to_owned(),
        );
        let permit = self.observations.reserve()?;
        self.observations
            .run(permit, move |store| {
                let mut statement = store.connection()?.prepare_cached(process_select!(
                    "WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND process_id > ?4
                     ORDER BY process_id LIMIT ?5"
                ))?;
                let rows = statement
                    .query_map(params![product, session, agent, after, limit as i64], read_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(BackgroundProcessPage::new(rows, limit))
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
        let permit = self.observations.reserve()?;
        self.observations
            .run(permit, move |store| {
                scan_page(store.connection()?, limit, after.as_ref())
            })
            .await
    }

    async fn abandon_background_processes(
        &self,
        request: AbandonBackgroundProcesses<'_>,
    ) -> Result<BackgroundAbandonment, StoreError> {
        let request = OwnedAbandon::try_from(request)?;
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| store.write(|tx| abandon(tx, &request)))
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
        let (expected, lease) = (expected.clone(), lease.clone());
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| {
                store.write(|tx| abandon_exact(tx, &expected, &lease))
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
        let permit = self.admissions.reserve()?;
        self.admissions
            .run(permit, move |store| {
                store.write_guarded(&guard, |tx| settle(tx, &settlement))
            })
            .await
    }
}

/// Use on the new-fact branch of the `tool.ended` transaction. A new start can
/// replace a reused process ID. Exact journal replay never enters this helper.
pub(super) fn register_background_process(
    tx: &Transaction<'_>,
    start: &BackgroundProcessStart,
    start_seq: i64,
    occurred_at: f64,
    directory_rev: i64,
) -> Result<(), StoreError> {
    let identity = &start.identity;
    let key = &identity.key;
    tx.prepare_cached(
        "UPDATE view_process_directory SET registered = 0, rev = ?5
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND process_id = ?4 AND registered",
    )?.execute(params![key.product_id, key.session_id, key.agent_id, key.process_id, directory_rev])?;
    tx.prepare_cached(
        "INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id, device_id, call_id,
            stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, log_path, start_seq, registered_at,
            registered, started_at, rev)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, 1, ?16, ?17)",
    )?.execute(params![
        key.product_id, key.session_id, key.agent_id, key.process_id, identity.device_id, identity.call_id,
        identity.stable_device_id, identity.runtime_instance_id, start.workspace_id, start.note,
        start.command, start.cwd, start.log_path, start_seq, occurred_at, start.started_at, directory_rev,
    ])?;
    tx.prepare_cached(
        "INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id,
            stable_device_id, runtime_instance_id, workspace_id, note, command, cwd, registered_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT (product_id, session_id, agent_id, process_id) DO UPDATE SET
            call_id = excluded.call_id, device_id = excluded.device_id,
            stable_device_id = excluded.stable_device_id,
            runtime_instance_id = excluded.runtime_instance_id,
            workspace_id = excluded.workspace_id, note = excluded.note,
            command = excluded.command, cwd = excluded.cwd,
            registered_at = excluded.registered_at",
    )?
    .execute(params![
        key.product_id,
        key.session_id,
        key.agent_id,
        key.process_id,
        identity.call_id,
        identity.device_id,
        identity.stable_device_id,
        identity.runtime_instance_id,
        start.workspace_id,
        start.note,
        start.command,
        start.cwd,
        occurred_at,
    ])?;
    Ok(())
}

pub(super) fn advance_process_directory(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
) -> Result<i64, StoreError> {
    tx.prepare_cached(
        "UPDATE view_agent SET process_directory_rev = process_directory_rev + 1
         WHERE product_id = ?1 AND session_id = ?2 AND parent_agent_id IS NULL
           AND creation_state = 'created' AND process_directory_rev < 9223372036854775807
         RETURNING process_directory_rev",
    )?.query_row([product_id, session_id], |row| row.get(0))
        .optional()?.ok_or(StoreError::InconsistentState)
}

fn close_directory_entry(
    tx: &Transaction<'_>,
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
    tx.prepare_cached(
        "UPDATE view_process_directory
         SET registered = 0, rev = ?7, outcome = ?8, started_at = COALESCE(?9, started_at),
             finished_at = ?10, duration_ms = ?11
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND process_id = ?4
           AND device_id = ?5 AND call_id = ?6 AND registered",
    )?.execute(params![
        key.product_id, key.session_id, key.agent_id, key.process_id, identity.device_id, identity.call_id,
        rev, outcome, origin.and_then(|value| value.started_at), origin.and_then(|value| value.finished_at),
        origin.and_then(|value| value.duration_ms),
    ])?;
    Ok(())
}

/// Stamp the process document after the parent transaction has assigned `rev`.
/// This reuses the same revision as its Journal commit or Inbox insertion.
pub(super) fn mark_background_processes(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
    revision: i64,
) -> Result<(), StoreError> {
    let changed = tx
        .prepare_cached(
            "UPDATE view_agent SET processes_rev = ?3
             WHERE session_id = ?1 AND agent_id = ?2 AND rev = ?3 AND processes_rev <= ?3 AND product_id = ?4",
        )?
        .execute(params![target.session_id, target.agent_id, revision, product_id])?;
    if changed != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn scan_page(
    connection: &Connection,
    limit: usize,
    after: Option<&BackgroundProcessKey>,
) -> Result<BackgroundProcessPage, StoreError> {
    let limit_sql = limit as i64;
    let rows = match after {
        Some(key) => connection
            .prepare_cached(process_select!(
                "WHERE (product_id, session_id, agent_id, process_id) > (?1, ?2, ?3, ?4)
                 ORDER BY product_id, session_id, agent_id, process_id LIMIT ?5"
            ))?
            .query_map(
                params![key.product_id, key.session_id, key.agent_id, key.process_id, limit_sql],
                read_row,
            )?
            .collect::<rusqlite::Result<_>>()?,
        None => connection
            .prepare_cached(process_select!(
                "ORDER BY product_id, session_id, agent_id, process_id LIMIT ?1"
            ))?
            .query_map([limit_sql], read_row)?
            .collect::<rusqlite::Result<_>>()?,
    };
    Ok(BackgroundProcessPage::new(rows, limit))
}

fn read_process(
    connection: &Connection,
    key: &BackgroundProcessKey,
) -> Result<Option<BackgroundProcess>, StoreError> {
    Ok(connection
        .prepare_cached(process_select!(
            "WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND process_id = ?4"
        ))?
        .query_row(
            params![key.product_id, key.session_id, key.agent_id, key.process_id],
            read_row,
        )
        .optional()?)
}

fn read_identity(row: &Row<'_>) -> rusqlite::Result<BackgroundProcessIdentity> {
    Ok(BackgroundProcessIdentity {
        key: BackgroundProcessKey {
            product_id: row.get(0)?,
            session_id: row.get(1)?,
            agent_id: row.get(2)?,
            process_id: row.get(3)?,
        },
        call_id: row.get(4)?,
        device_id: row.get(5)?,
        stable_device_id: row.get(6)?,
        runtime_instance_id: row.get(7)?,
    })
}

fn read_row(row: &Row<'_>) -> rusqlite::Result<BackgroundProcess> {
    Ok(BackgroundProcess {
        identity: read_identity(row)?,
        workspace_id: row.get(8)?,
        note: row.get(9)?,
        command: row.get::<_, Option<String>>(10)?.unwrap_or_default(),
        cwd: row.get::<_, Option<String>>(11)?.unwrap_or_default(),
        registered_at: row.get(12)?,
    })
}

fn settle(
    tx: &Transaction<'_>,
    settlement: &BackgroundProcessSettlement,
) -> Result<BackgroundSettlementOutcome, StoreError> {
    let key = &settlement.expected.key;
    let Some(registered) = read_process(tx, key)? else {
        return Ok(BackgroundSettlementOutcome::Ignored);
    };
    let Some(message) = settlement.notice(&registered)? else {
        return Ok(BackgroundSettlementOutcome::Ignored);
    };
    let target = target(key);
    let receipt = internal_inbox::put(tx, target, Some(&key.product_id), &message)?;
    // A committed settlement has already removed this exact row. Seeing a
    // replay while it is present means an inconsistent producer, not a new receipt.
    if !matches!(receipt.admission, MessageAdmission::Delivered(_)) {
        return Err(StoreError::InconsistentState);
    }
    let projection = receipt.projection.ok_or(StoreError::InconsistentState)?;
    mark_background_processes(tx, target, &key.product_id, projection.committed)?;
    if !delete_exact(tx, &registered.identity)? {
        return Err(StoreError::InconsistentState);
    }
    let InboxOrigin::BackgroundProcess(origin) = message.origin() else {
        return Err(StoreError::InconsistentState);
    };
    let directory_rev = advance_process_directory(tx, &key.product_id, &key.session_id)?;
    close_directory_entry(tx, &registered.identity, directory_rev, Some(origin))?;
    Ok(BackgroundSettlementOutcome::Settled {
        product_id: receipt.product_id,
        admission: receipt.admission,
        projection,
        directory_revision: directory_rev,
        wake: if message.wake() { receipt.wake } else { None },
    })
}

fn delete_exact(
    tx: &Transaction<'_>,
    identity: &BackgroundProcessIdentity,
) -> Result<bool, StoreError> {
    let key = &identity.key;
    Ok(tx
        .prepare_cached(
            "DELETE FROM background_process
             WHERE session_id = ?1 AND agent_id = ?2 AND process_id = ?3 AND call_id = ?4
               AND device_id = ?5 AND stable_device_id IS ?6 AND runtime_instance_id IS ?7
               AND product_id = ?8",
        )?
        .execute(params![
            key.session_id,
            key.agent_id,
            key.process_id,
            identity.call_id,
            identity.device_id,
            identity.stable_device_id,
            identity.runtime_instance_id,
            key.product_id,
        ])?
        == 1)
}

struct OwnedAbandon {
    session_id: String,
    product_id: String,
    auth_version: i64,
    key_version: i64,
    expires_at: f64,
    processes: Vec<(String, String)>,
}

impl TryFrom<AbandonBackgroundProcesses<'_>> for OwnedAbandon {
    type Error = StoreError;

    fn try_from(request: AbandonBackgroundProcesses<'_>) -> Result<Self, StoreError> {
        let ProductSource {
            product_id,
            product_auth_version,
            product_key_version,
            expires_at,
        } = request.product;
        if !valid_identifier(request.session_id)
            || !valid_identifier(product_id)
            || product_auth_version <= 0
            || product_key_version <= 0
            || !expires_at.is_finite()
            || request.processes.is_empty()
            || request
                .processes
                .iter()
                .any(|(agent, process)| !valid_identifier(agent) || !valid_identifier(process))
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(Self {
            session_id: request.session_id.to_owned(),
            product_id: product_id.to_owned(),
            auth_version: product_auth_version,
            key_version: product_key_version,
            expires_at,
            processes: request
                .processes
                .iter()
                .map(|(agent, process)| (agent.to_string(), process.to_string()))
                .collect(),
        })
    }
}

fn abandon(
    tx: &Transaction<'_>,
    request: &OwnedAbandon,
) -> Result<BackgroundAbandonment, StoreError> {
    // Trust the active JWT claims only after checking both versions and DB time.
    let (verified, owned): (bool, bool) = tx
        .prepare_cached(
            "SELECT EXISTS (
                 SELECT 1 FROM products WHERE id = ?2 AND status = 'enabled'
                   AND product_auth_version = ?3 AND product_key_version = ?4
                   AND ?5 > unixepoch('subsec')
             ), EXISTS (
                 SELECT 1 FROM view_agent WHERE session_id = ?1 AND parent_agent_id IS NULL
                   AND creation_state = 'created' AND product_id = ?2
             )",
        )?
        .query_row(
            params![
                request.session_id,
                request.product_id,
                request.auth_version,
                request.key_version,
                request.expires_at
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
    if !verified {
        return Err(StoreError::UnverifiedProduct);
    }
    if !owned {
        return Err(StoreError::AgentNotFound);
    }
    super::database::require_product_unarchived(tx, &request.product_id, &request.session_id)?;
    let mut delete = tx.prepare_cached(
        "DELETE FROM background_process WHERE session_id = ?1 AND agent_id = ?2 AND process_id = ?3
           AND product_id = ?4
         RETURNING product_id, session_id, agent_id, process_id, call_id, device_id, stable_device_id, runtime_instance_id",
    )?;
    let mut removed = Vec::new();
    // Each explicitly named key does a primary-key lookup. No whole-session
    // scan, parameter expansion or separate transaction per agent is needed.
    for (agent, process) in &request.processes {
        if let Some(identity) = delete
            .query_row(params![request.session_id, agent, process, request.product_id], read_identity)
            .optional()?
        {
            removed.push(identity);
        }
    }
    let directory_revision = if removed.is_empty() {
        None
    } else {
        let directory_rev = advance_process_directory(tx, &request.product_id, &request.session_id)?;
        for identity in &removed {
            close_directory_entry(tx, identity, directory_rev, None)?;
        }
        Some(directory_rev)
    };
    let agents: BTreeSet<_> = removed
        .iter()
        .map(|start| start.key.agent_id.as_str())
        .collect();
    let projections = agents
        .into_iter()
        .map(|agent_id| {
            bump_processes(
                tx,
                Target {
                    session_id: &request.session_id,
                    agent_id,
                },
                &request.product_id,
            )
        })
        .collect::<Result<_, _>>()?;
    Ok(BackgroundAbandonment {
        removed,
        projections,
        directory_revision,
    })
}

fn abandon_exact(
    tx: &Transaction<'_>,
    expected: &BackgroundProcessIdentity,
    lease: &LeaseToken,
) -> Result<BackgroundAbandonment, StoreError> {
    let key = &expected.key;
    if !read_process(tx, key)?.is_some_and(|registered| registered.identity == *expected) {
        return Ok(BackgroundAbandonment::default());
    }
    let (lease_product, _) = SqliteStore::require_lease_product(tx, &key.session_id, &key.agent_id, lease)?;
    if lease_product != key.product_id {
        return Err(StoreError::LeaseDenied);
    }
    if !delete_exact(tx, expected)? {
        return Err(StoreError::InconsistentState);
    }
    let directory_rev = advance_process_directory(tx, &key.product_id, &key.session_id)?;
    close_directory_entry(tx, expected, directory_rev, None)?;
    Ok(BackgroundAbandonment {
        directory_revision: Some(directory_rev),
        removed: vec![expected.clone()],
        projections: vec![bump_processes(tx, target(key), &key.product_id)?],
    })
}

fn bump_processes(
    tx: &Transaction<'_>,
    target: Target<'_>,
    product_id: &str,
) -> Result<BackgroundProcessRevision, StoreError> {
    let previous: i64 = tx
        .prepare_cached("SELECT rev FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3")?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| {
            row.get(0)
        })?;
    let committed = previous
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    let versions = ReceiptVersions::new(previous, committed)?;
    let changed = tx
        .prepare_cached(
            "UPDATE view_agent SET rev = ?3, processes_rev = ?3
             WHERE session_id = ?1 AND agent_id = ?2 AND rev = ?4 AND product_id = ?5",
        )?
        .execute(params![
            target.session_id,
            target.agent_id,
            committed,
            previous,
            product_id,
        ])?;
    if changed != 1 {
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

/// Only for the authorized whole-session archive transaction that removes the
/// live views in the same commit. Normal user abandonment advances process revisions.
pub(super) fn abandon_session_processes(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
) -> Result<Vec<BackgroundProcessIdentity>, StoreError> {
    Ok(tx
        .prepare_cached(
            "DELETE FROM background_process WHERE product_id = ?1 AND session_id = ?2
             RETURNING product_id, session_id, agent_id, process_id, call_id, device_id,
                       stable_device_id, runtime_instance_id",
        )?
        .query_map([product_id, session_id], read_identity)?
        .collect::<rusqlite::Result<_>>()?)
}

#[cfg(test)]
mod tests;
