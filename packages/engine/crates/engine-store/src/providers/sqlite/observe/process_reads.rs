use rusqlite::{OptionalExtension, Row, Transaction, params};

use crate::store::{
    StoreError,
    background_process::{
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessIdentity, BackgroundProcessKey,
    },
    observe::{ObserveAuthorization, ObserveError},
    process_reads::{
        PROCESS_DIRECTORY_CATCHUP, PROCESS_DIRECTORY_PAGE, ProcessDirectoryEntry,
        ProcessDirectoryBatch, ProcessDirectoryPage, ProcessDirectoryPosition, ProcessDirectoryRead, ProcessDirectoryResult,
        ProcessEntry, ProcessLogSource, ProcessReadStore, ProcessRecord,
        ProcessStart, ProcessState, directory_batch, log_lookup, publication_batch, select_log,
    },
};

use super::SqliteProvider;

const COLUMNS: &str = "b.agent_id, b.process_id, b.call_id, b.device_id,
    b.stable_device_id, b.runtime_instance_id, b.workspace_id, b.note, b.command, b.cwd, b.registered_at";
impl ProcessReadStore for SqliteProvider {
    async fn process_directory(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
        read: ProcessDirectoryRead,
    ) -> Result<ProcessDirectoryResult, ObserveError> {
        read.validate(session_id)?;
        let session = session_id.to_owned();
        self.observe(auth, move |tx, owner| directory(tx, owner, &session, read)).await
    }

    async fn process_directory_batch(
        &self, product_id: &str, session_id: &str, revision: i64,
    ) -> Result<Option<ProcessDirectoryBatch>, StoreError> {
        let (owner, session) = (product_id.to_owned(), session_id.to_owned());
        let permit = self.observations.reserve()?;
        self.observations.run(permit, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let result = directory(&tx, &owner, &session, ProcessDirectoryRead::Publish { revision });
            tx.commit()?;
            publication_batch(result)
        }).await
    }

    async fn process_log_source(
        &self,
        auth: ObserveAuthorization<'_>,
        key: &BackgroundProcessKey,
        call_id: Option<&str>,
    ) -> Result<Option<ProcessLogSource>, ObserveError> {
        log_lookup(key, call_id)?;
        let key = key.clone();
        let call_id = call_id.map(str::to_owned);
        self.observe(auth, move |tx, owner| {
            log_source(tx, owner, &key, call_id.as_deref())
        })
        .await
    }
}

fn require_owner(tx: &Transaction<'_>, owner: &str, session: &str) -> Result<(), ObserveError> {
    let allowed = tx.prepare_cached("SELECT EXISTS (SELECT 1 FROM view_agent
        WHERE session_id = ?1 AND product_id = ?2 AND parent_agent_id IS NULL AND creation_state = 'created')")?
        .query_row(params![session, owner], |row| row.get::<_, bool>(0))?;
    if !allowed {
        return Err(StoreError::AgentNotFound.into());
    }
    Ok(())
}

fn directory(
    tx: &Transaction<'_>,
    owner: &str,
    session: &str,
    read: ProcessDirectoryRead,
) -> Result<ProcessDirectoryResult, ObserveError> {
    let position = tx.prepare_cached(
        "SELECT process_directory_generation, process_directory_rev FROM view_agent
         WHERE product_id = ?1 AND session_id = ?2 AND parent_agent_id IS NULL
           AND creation_state = 'created'",
    )?.query_row(params![owner, session], |row| Ok(ProcessDirectoryPosition {
        generation: row.get(0)?,
        revision: row.get(1)?,
    })).optional()?.ok_or(StoreError::AgentNotFound)?;
    let rows = |filter: &str, values: &[&dyn rusqlite::ToSql]| -> Result<Vec<_>, ObserveError> {
        let mut statement = tx.prepare_cached(&format!(
            "SELECT {COLUMNS}, b.registered, b.outcome, b.started_at, b.finished_at,
                    b.duration_ms, b.start_seq, b.rev
             FROM view_process_directory b WHERE b.product_id = ?1 AND b.session_id = ?2 {filter}",
        ))?;
        let mut cursor = statement.query(values)?;
        let mut entries = Vec::new();
        while let Some(row) = cursor.next()? {
            let process = registration(owner, session, row)?;
            let is_registered: bool = row.get(11)?;
            let outcome: Option<String> = row.get(12)?;
            let record = ProcessRecord {
                entry: ProcessEntry::from(&process),
                call_id: process.identity.call_id.clone(),
                registered: is_registered,
                state: ProcessState::from_directory_outcome(outcome.as_deref())?,
                active: false,
                started_at: row.get(13)?,
                finished_at: row.get(14)?,
                duration_ms: row.get(15)?,
            };
            entries.push(ProcessDirectoryEntry {
                start_seq: row.get(16)?,
                revision: row.get(17)?,
                record,
                registration: is_registered.then_some(process),
            });
        }
        Ok(entries)
    };
    let page = |registered: bool, before: Option<i64>| {
        let limit = PROCESS_DIRECTORY_PAGE + 1;
        let entries = if let Some(before) = before {
            rows("AND b.registered = ?3 AND b.start_seq < ?4 ORDER BY b.start_seq DESC LIMIT ?5",
                &[&owner, &session, &registered, &before, &limit])
        } else {
            rows("AND b.registered = ?3 ORDER BY b.start_seq DESC LIMIT ?4",
                &[&owner, &session, &registered, &limit])
        }?;
        Ok::<_, ObserveError>(ProcessDirectoryPage::new(entries))
    };
    Ok(match read {
        ProcessDirectoryRead::Position => ProcessDirectoryResult::Position(position),
        ProcessDirectoryRead::Publish { revision } if position.revision == revision => {
            directory_batch(position, rows(
                "AND b.rev = ?3 ORDER BY b.start_seq LIMIT ?4",
                &[&owner, &session, &revision, &(PROCESS_DIRECTORY_CATCHUP + 1)],
            )?)
        }
        ProcessDirectoryRead::Open => ProcessDirectoryResult::Open {
            position,
            registered: page(true, None)?,
            history: page(false, None)?,
        },
        ProcessDirectoryRead::Page { generation, registered, before }
            if generation == position.generation => ProcessDirectoryResult::Page(page(registered, Some(before))?),
        ProcessDirectoryRead::Changes { generation, after }
            if generation == position.generation && after <= position.revision =>
        {
            let entries = rows("AND b.rev > ?3 ORDER BY b.rev, b.start_seq LIMIT ?4",
                &[&owner, &session, &after, &(PROCESS_DIRECTORY_CATCHUP + 1)])?;
            if entries.len() > PROCESS_DIRECTORY_CATCHUP as usize {
                ProcessDirectoryResult::Reset
            } else {
                ProcessDirectoryResult::Changes { position, entries }
            }
        }
        _ => ProcessDirectoryResult::Reset,
    })
}

fn log_source(
    tx: &Transaction<'_>,
    owner: &str,
    key: &BackgroundProcessKey,
    call_id: Option<&str>,
) -> Result<Option<ProcessLogSource>, ObserveError> {
    let (session, agent, process) = (&key.session_id, &key.agent_id, &key.process_id);
    if key.product_id != owner {
        return Err(StoreError::AgentNotFound.into());
    }
    require_owner(tx, owner, session)?;
    let eligible = tx.prepare_cached("SELECT EXISTS (SELECT 1 FROM view_agent
        WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND creation_state = 'created')")?
        .query_row(params![session, agent, owner], |row| row.get::<_, bool>(0))?;
    if !eligible {
        return Err(StoreError::AgentNotFound.into());
    }
    let registered = tx
        .prepare_cached(&format!(
            "SELECT {COLUMNS} FROM background_process b
        WHERE b.session_id = ?1 AND b.agent_id = ?2 AND b.process_id = ?3 AND b.product_id = ?4"
        ))?
        .query_row(params![session, agent, process, owner], |row| {
            registration(owner, session, row)
        })
        .optional()?;
    let active = registered
        .as_ref()
        .filter(|row| call_id.is_none_or(|id| id == row.identity.call_id));
    let selected = active.map(|row| row.identity.call_id.as_str()).or(call_id);
    let from = "FROM view_process_directory b WHERE b.product_id = ?1 AND b.session_id = ?2
        AND b.agent_id = ?3 AND b.process_id = ?4";
    // The directory primary key places device_id before call_id. Use the log
    // index for an explicit call so SQLite seeks past older starts of this process.
    let lookup = if selected.is_some() {
        "FROM view_process_directory b INDEXED BY view_process_directory_log
         WHERE b.product_id = ?1 AND b.session_id = ?2
           AND b.agent_id = ?3 AND b.process_id = ?4 AND b.call_id = ?5"
    } else {
        from
    };
    let mut statement = tx.prepare_cached(&format!(
        "SELECT {COLUMNS}, b.start_seq, b.log_path, b.started_at {lookup} LIMIT 2",
    ))?;
    let mut rows = if let Some(call) = selected {
        statement.query(params![owner, session, agent, process, call])?
    } else {
        statement.query(params![owner, session, agent, process])?
    };
    let mut starts = Vec::new();
    while let Some(row) = rows.next()? {
        let start = registration(owner, session, row)?;
        starts.push(ProcessStart {
            identity: start.identity,
            seq: row.get(11)?,
            workspace_id: start.workspace_id,
            log_path: row.get(12)?,
            note: start.note,
            command: start.command,
            cwd: start.cwd,
            occurred_at: start.registered_at,
            started_at: row.get(13)?,
        });
    }
    let replaced = match (active, starts.as_slice()) {
        (None, [start]) if selected.is_some() && start.identity.stable_device_id.is_some() => tx
            .prepare_cached(&format!(
                "SELECT EXISTS (SELECT 1 {from} AND b.start_seq > ?5 AND b.call_id <> ?6
                 AND b.stable_device_id IS ?7 AND b.runtime_instance_id IS ?8)"
            ))?
            .query_row(
                params![
                    owner, session, agent, process, start.seq, start.identity.call_id,
                    start.identity.stable_device_id, start.identity.runtime_instance_id,
                ],
                |row| row.get(0),
            )?,
        _ => false,
    };
    let config = tx.prepare_cached("SELECT a.config_seq, a.config, a.product_id, a.source_principal,
                p.product_auth_version, p.product_key_version FROM view_agent a JOIN products p ON p.id = a.product_id
            WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3
              AND a.config_seq > 0 AND a.config IS NOT NULL AND a.source_principal IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM archive_block x WHERE x.session_id = a.session_id AND x.product_id = a.product_id)")?
        .query_row(params![session, agent, owner], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))).optional()?;
    Ok(select_log(
        registered.as_ref(),
        active,
        starts,
        replaced,
        BackgroundProcessConfig::verified(config)?,
    ))
}

fn registration(owner: &str, session: &str, row: &Row<'_>) -> rusqlite::Result<BackgroundProcess> {
    Ok(BackgroundProcess {
        identity: BackgroundProcessIdentity {
            key: BackgroundProcessKey {
                product_id: owner.to_owned(),
                session_id: session.to_owned(),
                agent_id: row.get(0)?,
                process_id: row.get(1)?,
            },
            call_id: row.get(2)?,
            device_id: row.get(3)?,
            stable_device_id: row.get(4)?,
            runtime_instance_id: row.get(5)?,
        },
        workspace_id: row.get(6)?,
        note: row.get(7)?,
        command: row.get::<_, Option<String>>(8)?.unwrap_or_default(),
        cwd: row.get::<_, Option<String>>(9)?.unwrap_or_default(),
        registered_at: row.get(10)?,
    })
}
