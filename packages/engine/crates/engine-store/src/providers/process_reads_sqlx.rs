// Shared sqlx bindings. The provider calling this module owns the read transaction.
use sqlx_core::{from_row::FromRow, query_as::query_as, query_scalar::query_scalar, row::Row};

use crate::store::{
    StoreError,
    background_process::{
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessIdentity,
        BackgroundProcessKey, ProcessConfigRow,
    },
    observe::{ObserveAuthorization, ObserveError},
    process_reads::{
        PROCESS_DIRECTORY_CATCHUP, PROCESS_DIRECTORY_PAGE, ProcessDirectoryEntry,
        ProcessDirectoryBatch, ProcessDirectoryPage, ProcessDirectoryPosition, ProcessDirectoryRead, ProcessDirectoryResult,
        ProcessEntry, ProcessLogSource, ProcessReadStore, ProcessRecord,
        ProcessStart, ProcessState, directory_batch, log_lookup, publication_batch, select_log,
    },
};

// MySQL uses binary collation for exact identities. Decode these text
// projections as UTF-8 without changing any lookup predicate or ordering.
const COLUMNS: &str = if MYSQL {
    "b.agent_id COLLATE utf8mb4_0900_ai_ci, b.process_id COLLATE utf8mb4_0900_ai_ci,
     b.call_id COLLATE utf8mb4_0900_ai_ci, b.device_id COLLATE utf8mb4_0900_ai_ci,
     b.stable_device_id COLLATE utf8mb4_0900_ai_ci, b.runtime_instance_id COLLATE utf8mb4_0900_ai_ci,
     b.workspace_id COLLATE utf8mb4_0900_ai_ci, b.note, b.command COLLATE utf8mb4_0900_ai_ci,
     b.cwd COLLATE utf8mb4_0900_ai_ci, b.registered_at"
} else {
    "b.agent_id, b.process_id, b.call_id, b.device_id,
     b.stable_device_id, b.runtime_instance_id, b.workspace_id, b.note, b.command, b.cwd, b.registered_at"
};
const OUTCOME: &str = if MYSQL { "b.outcome COLLATE utf8mb4_0900_ai_ci" } else { "b.outcome" };
const NULL_SAFE_EQUALS: &str = if MYSQL { "<=>" } else { "IS NOT DISTINCT FROM" };
const PROCESS_DIGEST: &str = if MYSQL {
    "b.process_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256)) AND "
} else { "" };
const CALL_DIGEST: &str = if MYSQL {
    "b.call_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256)) AND "
} else { "" };
const CONFIG_PRODUCT: &str = if MYSQL { "a.product_id COLLATE utf8mb4_0900_ai_ci" } else { "a.product_id" };

// These statements contain only static predicates. Bind values with sqlx.
fn sql(statement: &str) -> String {
    if MYSQL {
        return statement.to_owned();
    }
    let mut parts = statement.split('?');
    let mut result = parts.next().unwrap_or_default().to_owned();
    for (i, part) in parts.enumerate() {
        use std::fmt::Write as _;
        write!(result, "${}{part}", i + 1).expect("writing to String");
    }
    result
}

type DbProcess = (
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    DbNote,
    Option<String>,
    Option<String>,
    f64,
);

type DbStart = (
    String, String, String, String, Option<String>, Option<String>, Option<String>, DbNote,
    Option<String>, Option<String>, f64, i64, Option<DbNote>, Option<f64>,
);

struct DbDirectory {
    process: DbProcess,
    is_registered: bool,
    outcome: Option<String>,
    started_at: Option<f64>,
    finished_at: Option<f64>,
    duration_ms: Option<f64>,
    start_seq: i64,
    revision: i64,
}

impl<'r> FromRow<'r, DbRow> for DbDirectory {
    fn from_row(row: &'r DbRow) -> Result<Self, sqlx_core::Error> {
        Ok(Self {
            process: (
                row.try_get(0)?,
                row.try_get(1)?,
                row.try_get(2)?,
                row.try_get(3)?,
                row.try_get(4)?,
                row.try_get(5)?,
                row.try_get(6)?,
                row.try_get(7)?,
                row.try_get(8)?,
                row.try_get(9)?,
                row.try_get(10)?,
            ),
            is_registered: row.try_get(11)?,
            outcome: row.try_get(12)?,
            started_at: row.try_get(13)?,
            finished_at: row.try_get(14)?,
            duration_ms: row.try_get(15)?,
            start_seq: row.try_get(16)?,
            revision: row.try_get(17)?,
        })
    }
}

fn registration(owner: &str, session: &str, row: DbProcess) -> Result<BackgroundProcess, StoreError> {
    let (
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
    ) = row;
    Ok(BackgroundProcess {
        identity: BackgroundProcessIdentity {
            key: BackgroundProcessKey {
                product_id: owner.to_owned(),
                session_id: session.to_owned(),
                agent_id,
                process_id,
            },
            call_id,
            device_id,
            stable_device_id,
            runtime_instance_id,
        },
        workspace_id,
        note: decode_note(note)?,
        command: command.unwrap_or_default(),
        cwd: cwd.unwrap_or_default(),
        registered_at,
    })
}

impl ProcessReadStore for Provider {
    async fn process_directory(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
        read: ProcessDirectoryRead,
    ) -> Result<ProcessDirectoryResult, ObserveError> {
        read.validate(session_id)?;
        let session = session_id.to_owned();
        self.observe(auth, move |conn, owner| {
            Box::pin(async move { directory(conn, &owner, &session, read).await })
        }).await
    }

    async fn process_directory_batch(
        &self, product_id: &str, session_id: &str, revision: i64,
    ) -> Result<Option<ProcessDirectoryBatch>, StoreError> {
        read_publication_batch(self, product_id, session_id, revision).await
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
        self.observe(auth, move |conn, owner| {
            Box::pin(async move { log_source(conn, &owner, &key, call_id.as_deref()).await })
        })
        .await
    }
}

async fn require_owner(
    conn: &mut Connection,
    owner: &str,
    session: &str,
) -> Result<(), ObserveError> {
    let allowed: bool = query_scalar(&sql("SELECT EXISTS (SELECT 1 FROM view_agent
        WHERE session_id = ? AND product_id = ? AND parent_agent_id IS NULL AND creation_state = 'created')"))
        .bind(session).bind(owner).fetch_one(conn).await.map_err(backend)?;
    if !allowed {
        return Err(StoreError::AgentNotFound.into());
    }
    Ok(())
}

async fn directory(
    conn: &mut Connection,
    owner: &str,
    session: &str,
    read: ProcessDirectoryRead,
) -> Result<ProcessDirectoryResult, ObserveError> {
    let (generation, revision) = query_as(&sql(
        "SELECT process_directory_generation, process_directory_rev FROM view_agent
         WHERE product_id = ? AND session_id = ? AND parent_agent_id IS NULL
           AND creation_state = 'created'",
    ))
    .bind(owner)
    .bind(session)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::AgentNotFound)?;
    let position = ProcessDirectoryPosition { generation, revision };
    Ok(match read {
        ProcessDirectoryRead::Position => ProcessDirectoryResult::Position(position),
        ProcessDirectoryRead::Publish { revision } if position.revision == revision => {
            let statement = directory_query("", "AND b.rev = ? ORDER BY b.start_seq LIMIT ?");
            let rows = query_as(&statement).bind(owner).bind(session).bind(revision)
                .bind(PROCESS_DIRECTORY_CATCHUP + 1).fetch_all(&mut *conn).await.map_err(backend)?;
            directory_batch(position, directory_entries(owner, session, rows)?)
        }
        ProcessDirectoryRead::Open => ProcessDirectoryResult::Open {
            position,
            registered: directory_page(conn, owner, session, true, None).await?,
            history: directory_page(conn, owner, session, false, None).await?,
        },
        ProcessDirectoryRead::Page { generation, registered, before }
            if generation == position.generation =>
        {
            ProcessDirectoryResult::Page(directory_page(conn, owner, session, registered, Some(before)).await?)
        }
        ProcessDirectoryRead::Changes { generation, after }
            if generation == position.generation && after <= position.revision =>
        {
            let statement = directory_query("", "AND b.rev > ? ORDER BY b.rev, b.start_seq LIMIT ?");
            let rows = query_as(&statement).bind(owner).bind(session).bind(after)
                .bind(PROCESS_DIRECTORY_CATCHUP + 1).fetch_all(&mut *conn).await.map_err(backend)?;
            if rows.len() > PROCESS_DIRECTORY_CATCHUP as usize {
                ProcessDirectoryResult::Reset
            } else {
                ProcessDirectoryResult::Changes {
                    position,
                    entries: directory_entries(owner, session, rows)?,
                }
            }
        }
        _ => ProcessDirectoryResult::Reset,
    })
}

fn directory_query(index_hint: &str, filter: &str) -> String {
    sql(&format!(
        "SELECT {COLUMNS}, b.registered, {OUTCOME}, b.started_at, b.finished_at,
                b.duration_ms, b.start_seq, b.rev
         FROM view_process_directory b {index_hint}
         WHERE b.product_id = ? AND b.session_id = ? {filter}",
    ))
}

async fn directory_page(
    conn: &mut Connection,
    owner: &str,
    session: &str,
    registered: bool,
    before: Option<i64>,
) -> Result<ProcessDirectoryPage, ObserveError> {
    // MySQL can otherwise prefer the identity index and sort the full session
    // history. The page index can seek directly to the requested start sequence.
    let index_hint = if MYSQL { "FORCE INDEX (view_process_directory_page)" } else { "" };
    let statement = directory_query(index_hint, if before.is_some() {
        "AND b.registered = ? AND b.start_seq < ? ORDER BY b.start_seq DESC LIMIT ?"
    } else {
        "AND b.registered = ? ORDER BY b.start_seq DESC LIMIT ?"
    });
    let mut read = query_as(&statement).bind(owner).bind(session).bind(registered);
    if let Some(before) = before {
        read = read.bind(before);
    }
    let rows = read.bind(PROCESS_DIRECTORY_PAGE + 1).fetch_all(conn).await.map_err(backend)?;
    Ok(ProcessDirectoryPage::new(directory_entries(owner, session, rows)?))
}

fn directory_entries(
    owner: &str,
    session: &str,
    rows: Vec<DbDirectory>,
) -> Result<Vec<ProcessDirectoryEntry>, StoreError> {
    rows.into_iter().map(|row| {
        let process = registration(owner, session, row.process)?;
        let record = ProcessRecord {
            entry: ProcessEntry::from(&process),
            call_id: process.identity.call_id.clone(),
            registered: row.is_registered,
            state: ProcessState::from_directory_outcome(row.outcome.as_deref())?,
            active: false,
            started_at: row.started_at,
            finished_at: row.finished_at,
            duration_ms: row.duration_ms,
        };
        Ok(ProcessDirectoryEntry {
            start_seq: row.start_seq,
            revision: row.revision,
            record,
            registration: row.is_registered.then_some(process),
        })
    }).collect()
}

async fn log_source(
    conn: &mut Connection,
    owner: &str,
    key: &BackgroundProcessKey,
    call_id: Option<&str>,
) -> Result<Option<ProcessLogSource>, ObserveError> {
    let (session, agent, process) = (&key.session_id, &key.agent_id, &key.process_id);
    if key.product_id != owner {
        return Err(StoreError::AgentNotFound.into());
    }
    require_owner(conn, owner, session).await?;
    let eligible: bool = query_scalar(&sql("SELECT EXISTS (SELECT 1 FROM view_agent
        WHERE session_id = ? AND agent_id = ? AND product_id = ? AND creation_state = 'created')"))
    .bind(session)
    .bind(agent)
    .bind(owner)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if !eligible {
        return Err(StoreError::AgentNotFound.into());
    }
    let registered = sql(&format!(
        "SELECT {COLUMNS} FROM background_process b
        WHERE b.product_id = ? AND b.session_id = ? AND b.agent_id = ? AND {}b.process_id = ?",
        if MYSQL { "b.process_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256)) AND " } else { "" }
    ));
    let mut query = query_as::<_, DbProcess>(&registered)
        .bind(owner)
        .bind(session)
        .bind(agent);
    if MYSQL {
        query = query.bind(process);
    }
    let registered = query.bind(process)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .map(|row| registration(owner, session, row))
    .transpose()?;
    let active = registered
        .as_ref()
        .filter(|row| call_id.is_none_or(|id| id == row.identity.call_id));
    let selected = active.map(|row| row.identity.call_id.as_str()).or(call_id);
    let index_hint = if MYSQL { "FORCE INDEX (view_process_directory_identity)" } else { "" };
    let from = format!(
        "FROM view_process_directory b {index_hint} WHERE b.product_id = ? AND b.session_id = ?
           AND b.agent_id = ? AND {PROCESS_DIGEST}b.process_id = ?"
    );
    let filter = if selected.is_some() {
        format!("AND {CALL_DIGEST}b.call_id = ?")
    } else {
        String::new()
    };
    let statement = sql(&format!(
        "SELECT {COLUMNS}, b.start_seq, b.log_path, b.started_at {from} {filter} LIMIT 2",
    ));
    let mut read = query_as::<_, DbStart>(&statement).bind(owner).bind(session).bind(agent);
    if MYSQL {
        read = read.bind(process);
    }
    read = read.bind(process);
    if let Some(call) = selected {
        if MYSQL {
            read = read.bind(call);
        }
        read = read.bind(call);
    }
    let starts = read
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|(agent, process, call, device, stable, runtime, workspace, note, command, cwd, at, seq, log, started)| {
            let row = registration(owner, session, (agent, process, call, device, stable, runtime, workspace, note, command, cwd, at))?;
            Ok(ProcessStart {
                identity: row.identity,
                seq,
                workspace_id: row.workspace_id,
                log_path: log.map(decode_note).transpose()?,
                note: row.note,
                command: row.command,
                cwd: row.cwd,
                occurred_at: row.registered_at,
                started_at: started,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let replaced = match (active, starts.as_slice()) {
        (None, [start]) if selected.is_some() && start.identity.stable_device_id.is_some() => {
            let statement = sql(&format!(
                "SELECT EXISTS (SELECT 1 {from} AND b.start_seq > ? AND b.call_id <> ?
                 AND b.stable_device_id {NULL_SAFE_EQUALS} ?
                 AND b.runtime_instance_id {NULL_SAFE_EQUALS} ?)",
            ));
            let mut lookup = query_scalar(&statement).bind(owner).bind(session).bind(agent);
            if MYSQL {
                lookup = lookup.bind(process);
            }
            lookup.bind(process)
                .bind(start.seq)
                .bind(&start.identity.call_id)
                .bind(start.identity.stable_device_id.as_deref())
                .bind(start.identity.runtime_instance_id.as_deref())
                .fetch_one(&mut *conn)
                .await
                .map_err(backend)?
        }
        _ => false,
    };
    let config = query_as::<_, ProcessConfigRow>(&sql(&format!(
        "SELECT a.config_seq, a.config, {CONFIG_PRODUCT}, a.source_principal,
                p.product_auth_version, p.product_key_version FROM view_agent a JOIN products p ON p.id = a.product_id
         WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ?
           AND a.config_seq > 0 AND a.config IS NOT NULL AND a.source_principal IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block x
               WHERE x.product_id = a.product_id AND x.session_id = a.session_id)"
    )))
    .bind(session).bind(agent).bind(owner).fetch_optional(conn).await.map_err(backend)?;
    Ok(select_log(
        registered.as_ref(),
        active,
        starts,
        replaced,
        BackgroundProcessConfig::verified(config)?,
    ))
}
