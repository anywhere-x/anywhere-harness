use std::{
    fs::File,
    io::{self, Read},
    path::Path,
    time::Duration,
};

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};

use crate::store::{RunWriteGuard, StoreError};

#[cfg(feature = "database-contract-tests")]
#[path = "journal_read_meter.rs"]
mod journal_read_meter;

const APPLICATION_MARK: [u8; 4] = *b"ANWH";
const APPLICATION_ID: i32 = i32::from_be_bytes(APPLICATION_MARK);
use crate::providers::migration::{self, VERSION as SCHEMA_VERSION};
const SCHEMA: &str = include_str!("schema.sql");
const OPEN_FLAGS: OpenFlags =
    OpenFlags::SQLITE_OPEN_READ_WRITE.union(OpenFlags::SQLITE_OPEN_NO_MUTEX);

// Only comparisons use this expression. Facts and new deadlines use SQLite's
// unshifted statement clock even when the comparison fixture advances time.
#[cfg(feature = "database-contract-tests")]
macro_rules! comparison_now {
    () => { "(unixepoch('subsec') + anywhere_test_clock_offset_s())" };
}
#[cfg(not(feature = "database-contract-tests"))]
macro_rules! comparison_now {
    () => { "unixepoch('subsec')" };
}
pub(super) use comparison_now;

/// Connection to the engine-owned SQLite database. Use from blocking work.
pub struct SqliteStore {
    connection: Option<Connection>,
    /// CF-30: the mask builder and its bounded memo, shared with the provider
    /// and its other connections, so a factory wired later is seen by all.
    pub(super) masks: crate::store::step_mask::MaskState,
}

impl SqliteStore {
    /// Open an engine database, or initialize a new database at a vacant path.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let path = std::path::absolute(path)?;
        if !path.try_exists()? {
            initialize(&path)?;
        }
        check_header(&path)?;
        let connection = Connection::open_with_flags(&path, OPEN_FLAGS)?;
        // All lock waits of one BEGIN IMMEDIATE — this timeout once for each of
        // its two locks — must finish inside the Runtime's 3-second commit window.
        connection.busy_timeout(Duration::from_millis(750))?;
        Self::validate_schema(&connection, SCHEMA_VERSION)?;
        let vacuum_mode: i32 = connection.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
        if vacuum_mode == 1 {
            connection.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        }
        connection.pragma_update(None, "foreign_keys", true)?;
        #[cfg(feature = "database-contract-tests")]
        let connection = journal_read_meter::attach(connection, &path)?;
        #[cfg(feature = "database-contract-tests")]
        Self::set_connection_clock_offset(&connection, 0.0)?;
        Ok(Self {
            connection: Some(connection),
            masks: crate::store::step_mask::MaskState::new(),
        })
    }

    fn validate_schema(connection: &Connection, expected: i32) -> Result<(), StoreError> {
        // Check the schema identity and the exact keys used to locate source
        // facts and enforce a single allocation order within each session.
        let identity: (i32, i32, bool, bool, bool, bool) = connection.query_row(
            "SELECT application_id, user_version,
                EXISTS (
                    SELECT 1 FROM pragma_index_list('journal') AS idx
                    WHERE idx.name = 'journal_source_key' AND idx.\"unique\" = 1 AND idx.partial = 1
                      AND (SELECT count(*) = 4 AND count(CASE WHEN coll = 'BINARY'
                               AND (seqno, name) IN ((0, 'product_id'), (1, 'session_id'), (2, 'agent_id'), (3, 'source_key'))
                               THEN 1 END) = 4
                           FROM pragma_index_xinfo(idx.name) WHERE key = 1)
                ),
                EXISTS (SELECT 1 FROM pragma_table_info('device_endpoint_bindings') WHERE name = 'reconnect_digest')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('device_endpoint_bindings') WHERE name = 'binding_kind')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('inbox') WHERE name = 'input_format')
                 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'view_input_result')
                 -- Admission deduplication and withdrawal address a pending input through
                 -- this index (`INDEXED BY`). Name the exact key so a database whose index
                 -- was dropped or rebuilt on another key is refused, not scanned.
                 AND EXISTS (SELECT 1 FROM pragma_index_list('inbox') AS idx
                             WHERE idx.name = 'inbox_pending_request' AND idx.partial = 1
                               AND (SELECT count(*) = 5 AND count(CASE WHEN (seqno, name) IN
                                       ((0, 'product_id'), (1, 'session_id'), (2, 'agent_id'),
                                        (3, 'request_id'), (4, 'arrival')) THEN 1 END) = 5
                                   FROM pragma_index_xinfo(idx.name) WHERE key = 1)),
                EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'creation_request_id')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('archive_block') WHERE name = 'creation_request_id')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'creation_content_digest' AND type = 'BLOB')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('archive_block') WHERE name = 'creation_content_digest' AND type = 'BLOB')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('archive_block') WHERE name = 'is_main' AND type = 'INTEGER'),
                EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'journal_head')
                 -- BL-30: the agent name column, nullable for every row written before it.
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent')
                             WHERE name = 'agent_name' AND type = 'TEXT' AND \"notnull\" = 0)
                 AND (SELECT count(*) = 2 FROM pragma_table_info('view_agent')
                      WHERE name IN ('model_metrics', 'compaction_archives') AND type = 'TEXT' AND \"notnull\" = 0)
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'inherited_subagents')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'config_sources')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'last_input_at' AND type = 'REAL')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'subagent_result' AND type = 'TEXT')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'answer_seq' AND type = 'INTEGER' AND \"notnull\" = 0)
                 AND NOT EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'subagent_result_public')
                 AND NOT EXISTS (SELECT 1 FROM pragma_table_info('view_context') WHERE name = 'public_output')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'dispatch_run' AND type = 'TEXT')
                 AND (SELECT count(*) = 2 FROM pragma_table_info('view_agent')
                      WHERE name IN ('first_round_started_at', 'first_round_finished_at') AND type = 'REAL')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'environment_notice_step' AND type = 'INTEGER')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent') WHERE name = 'rewind_seq' AND type = 'INTEGER')
                 AND (SELECT COUNT(*) = 2 FROM pragma_table_info('view_agent')
                      WHERE name IN ('process_directory_rev', 'process_directory_generation') AND type = 'INTEGER')
                 AND EXISTS (SELECT 1 FROM pragma_index_list('view_process_directory')
                             WHERE name = 'view_process_directory_changes')
                 AND (SELECT count(*) = 2 FROM pragma_table_info('background_process')
                      WHERE name IN ('command', 'cwd') AND type = 'TEXT' AND \"notnull\" = 0)
                 AND (SELECT count(*) = 2 FROM pragma_table_info('view_process_directory')
                      WHERE name IN ('command', 'cwd') AND type = 'TEXT' AND \"notnull\" = 0)
                 AND EXISTS (SELECT 1 FROM pragma_table_info('view_agent')
                             WHERE name = 'subagent_change_rev' AND type = 'INTEGER')
                 AND EXISTS (SELECT 1 FROM pragma_index_list('view_agent')
                             WHERE name = 'view_agent_child_changes')
                 -- The lease claim's owner read looks the agent up by (session_id, agent_id)
                 -- with no product to narrow on. Name the index so a database without it is
                 -- refused instead of degrading every claim into a scan of view_agent.
                 AND EXISTS (SELECT 1 FROM pragma_index_list('view_agent') AS idx
                             WHERE idx.name = 'view_agent_local_identity' AND idx.partial = 0
                               AND (SELECT group_concat(name, ',') FROM pragma_index_info(idx.name)) = 'session_id,agent_id')
                 AND (SELECT count(*) = 2 FROM pragma_index_list('view_agent')
                      WHERE name IN ('view_agent_child_active', 'view_agent_child_pending') AND partial = 1)
                 AND (SELECT COUNT(*) = 2 FROM pragma_table_info('view_run_step')
                      WHERE name IN ('approval_config', 'approval_config_digest') AND type = 'TEXT')
                 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'view_compaction_input')
                 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'view_review_input')
                 AND EXISTS (SELECT 1 FROM pragma_index_list('view_subagent_detail_source')
                             WHERE name = 'view_subagent_detail_arguments')
                 AND (SELECT count(*) = 4 AND count(CASE WHEN (pk, name) IN
                         ((1, 'product_id'), (2, 'session_id'), (3, 'agent_id'), (4, 'source_key')) THEN 1 END) = 4
                      FROM pragma_table_info('run_source_identity') WHERE pk > 0)
                 AND EXISTS (SELECT 1 FROM pragma_table_info('run_source_identity')
                             WHERE name = 'batch_digest' AND type = 'BLOB')
                 AND (SELECT count(*) = 6 FROM pragma_table_info('run_source_identity')
                      WHERE name IN ('block_call_id', 'block_kind', 'consumed_at', 'delivery_digest',
                                   'creation_digest', 'creation_format_version'))
                 AND EXISTS (SELECT 1 FROM pragma_index_list('run_source_identity')
                             WHERE name = 'run_input_source_position')
                 AND (SELECT count(*) = 2 FROM pragma_table_info('hook_boundary_position')
                      WHERE name IN ('input_seq', 'compaction_seq') AND type = 'INTEGER')
                 AND EXISTS (SELECT 1 FROM pragma_table_info('compaction_receipt')
                             WHERE name = 'result_digest' AND type = 'BLOB' AND \"notnull\" = 1)
                 AND (SELECT count(*) = 4 AND count(CASE WHEN (pk, name, type) IN
                         ((1, 'product_id', 'TEXT'), (2, 'session_id', 'TEXT'),
                          (3, 'agent_id', 'TEXT'), (4, 'call_id', 'TEXT')) THEN 1 END) = 4
                      FROM pragma_table_info('completed_tool_call_identity') WHERE pk > 0)
                 AND (SELECT count(*) = 2 FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = 'journal'
                      AND name IN ('journal_record_run_source_identity', 'journal_remove_run_source_identity'))
                 AND (SELECT count(*) = 3 AND count(CASE WHEN (pk, name) IN
                         ((1, 'product_id'), (2, 'session_id'), (3, 'run_id')) THEN 1 END) = 3
                      FROM pragma_table_info('run_identity') WHERE pk > 0)
                 AND EXISTS (
                    SELECT 1 FROM pragma_index_list('journal') AS idx
                    WHERE idx.name = 'journal_session_sequence' AND idx.\"unique\" = 1 AND idx.partial = 0
                      AND (SELECT count(*) = 3 AND count(CASE WHEN coll = 'BINARY'
                               AND (seqno, name) IN ((0, 'product_id'), (1, 'session_id'), (2, 'seq')) THEN 1 END) = 3
                           FROM pragma_index_xinfo(idx.name) WHERE key = 1)
                 ) AND (SELECT count(*) = 2 AND count(CASE WHEN (pk, name, type) IN
                         ((1, 'product_id', 'TEXT'), (2, 'request_id', 'TEXT')) THEN 1 END) = 2
                      FROM pragma_table_info('product_rotation_receipts') WHERE pk > 0)
             FROM pragma_application_id(), pragma_user_version()",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        )?;
        if identity != (APPLICATION_ID, expected, true, true, true, true) {
            return Err(StoreError::UnsupportedDatabase);
        }
        check_partial_index_predicates(connection)
    }

    /// [`Self::open`], sharing the provider's mask builder and memo so every
    /// connection of one provider projects with the same frozen rules.
    pub(crate) fn open_with_masks(
        path: &Path,
        masks: crate::store::step_mask::MaskState,
    ) -> Result<Self, StoreError> {
        let mut store = Self::open(path)?;
        store.masks = masks;
        Ok(store)
    }


    pub(super) fn connection(&self) -> Result<&Connection, StoreError> {
        self.connection.as_ref().ok_or(StoreError::ConnectionLost)
    }

    /// Advance only the comparison clock of this test connection.
    #[cfg(feature = "database-contract-tests")]
    pub fn set_test_clock_offset(&self, seconds: f64) -> Result<(), StoreError> {
        Self::set_connection_clock_offset(self.connection()?, seconds)
    }

    /// Initialize the same test comparison clock on a caller-owned connection.
    #[cfg(feature = "database-contract-tests")]
    pub fn set_connection_clock_offset(connection: &Connection, seconds: f64) -> Result<(), StoreError> {
        if !seconds.is_finite() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid test clock offset").into());
        }
        connection.create_scalar_function(
            "anywhere_test_clock_offset_s",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8
                | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
            move |_| Ok(seconds),
        )?;
        Ok(())
    }

    pub(super) fn reclaim_storage(&mut self) -> Result<(u32, u32), StoreError> {
        let connection = self.connection()?;
        if !connection.is_autocommit() {
            return Err(io::Error::other("storage reclamation requires no active transaction").into());
        }
        let free_pages = || connection.query_row("PRAGMA freelist_count", [], |row| row.get(0));
        let before = free_pages()?;
        if before == 0 {
            return Ok((0, 0));
        }
        let mut vacuum = connection.prepare("PRAGMA incremental_vacuum(256)")?;
        let mut rows = vacuum.query([])?;
        while rows.next()?.is_some() {}
        Ok((before, free_pages()?))
    }

    #[cfg(test)]
    pub(super) fn connection_mut(&mut self) -> &mut Connection {
        self.connection
            .as_mut()
            .expect("fixture connection should be open")
    }

    pub(super) fn write<T>(
        &mut self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.write_inner(None, operation)
    }

    pub(super) fn write_guarded<T>(
        &mut self,
        guard: &RunWriteGuard,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.write_inner(Some(guard), operation)
    }

    fn write_inner<T>(
        &mut self,
        guard: Option<&RunWriteGuard>,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let connection = self.connection.as_mut().ok_or(StoreError::ConnectionLost)?;
        let caller_error = |error, committing| {
            if guard.is_some() {
                run_write_error(error, committing)
            } else {
                error
            }
        };
        let result = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(transaction) => {
                // BEGIN IMMEDIATE may have waited on another connection. Only
                // here has the transaction obtained SQLite's write lock.
                match guard
                    .map_or(Ok(()), RunWriteGuard::check)
                    .and_then(|()| operation(&transaction))
                {
                    Ok(value) => transaction
                        .commit()
                        .map(|()| value)
                        .map_err(|error| caller_error(error.into(), true)),
                    Err(error) => Err(caller_error(error, false)),
                }
            }
            Err(error) => Err(caller_error(error.into(), false)),
        };
        if !connection.is_autocommit() {
            // A failed rollback invalidates the connection. Dropping it releases its native locks.
            drop(self.connection.take());
            return result.and(Err(StoreError::ConnectionLost));
        }
        result
    }
}

fn run_write_error(error: StoreError, committing: bool) -> StoreError {
    let StoreError::Backend(source) = error else {
        return error;
    };
    let sqlite = source
        .downcast_ref::<rusqlite::Error>()
        .and_then(rusqlite::Error::sqlite_error_code);
    match sqlite {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => StoreError::Retryable(source),
        Some(ErrorCode::SystemIoFailure) if committing => StoreError::CommitUnknown(source),
        _ => StoreError::Backend(source),
    }
}

/// Every partial index the code addresses by name. A partial index *is* its
/// WHERE clause: one rebuilt under the same name and key but a different
/// predicate passes a name-and-key check and then silently misses rows. The
/// predicate is compared as text against `SCHEMA` itself, so it is written in
/// exactly one place.
const NAMED_PARTIAL_INDEXES: &[&str] = &[
    "journal_source_key",
    "inbox_pending_request",
    "view_agent_child_active",
    "view_agent_child_pending",
];

/// The text after `WHERE` of one `CREATE [UNIQUE] INDEX` statement in `schema`.
/// SQLite stores a created index's statement text as written, so the stored
/// `sqlite_schema.sql` ends with the same predicate. Whitespace is collapsed
/// on both sides before they are compared.
fn index_predicate<'a>(schema: &'a str, name: &str) -> Option<&'a str> {
    let needle = format!("INDEX {name} ON ");
    let start = schema.find(&needle)? + needle.len();
    let rest = &schema[start..];
    let end = rest.find(';')?;
    where_predicate(&rest[..end])
}

/// The text after the `WHERE` keyword of one index statement. The keyword is
/// located as a word, so a statement written across lines with the keyword at
/// the start of an indented line is found the same as one written inline.
fn where_predicate(statement: &str) -> Option<&str> {
    let boundary = |c: Option<char>| c.is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
    statement.match_indices("WHERE").find_map(|(position, matched)| {
        let before = statement[..position].chars().next_back();
        let after = statement[position + matched.len()..].chars().next();
        if boundary(before) && boundary(after) {
            Some(statement[position + matched.len()..].trim())
        } else {
            None
        }
    })
}

/// Collapse runs of whitespace into one space and trim, so an index whose
/// statement was written across lines or with different indentation than the
/// schema file still compares equal to the schema's own text.
fn normalize_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Refuse a database whose named partial index carries a different predicate
/// than the one the schema declares. Read-only: nothing is rebuilt.
fn check_partial_index_predicates(connection: &Connection) -> Result<(), StoreError> {
    let mut statement = connection.prepare(
        "SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = ?1",
    )?;
    for name in NAMED_PARTIAL_INDEXES {
        let expected = index_predicate(SCHEMA, name).ok_or(StoreError::UnsupportedDatabase)?;
        let stored: Option<String> = statement
            .query_row([name], |row| row.get(0))
            .optional()?;
        let stored = stored.ok_or(StoreError::UnsupportedDatabase)?;
        let predicate = normalize_whitespace(
            where_predicate(&stored).ok_or(StoreError::UnsupportedDatabase)?,
        );
        if predicate != normalize_whitespace(expected) {
            return Err(StoreError::UnsupportedDatabase);
        }
    }
    Ok(())
}

fn header_version(path: &Path) -> Result<i32, StoreError> {
    // Verify the database ownership mark before opening a connection that could recover a hot journal.
    // SQLite file-header offsets 60 and 68 are the user version and application ID.
    let mut header = [0; 72];
    match File::open(path)?.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(StoreError::UnsupportedDatabase);
        }
        Err(error) => return Err(error.into()),
    }
    if &header[..16] != b"SQLite format 3\0" || header[68..72] != APPLICATION_MARK {
        return Err(StoreError::UnsupportedDatabase);
    }
    Ok(i32::from_be_bytes(header[60..64].try_into().expect("SQLite version field")))
}

fn check_header(path: &Path) -> Result<(), StoreError> {
    let found = header_version(path)?;
    if found != SCHEMA_VERSION {
        return Err(StoreError::SqliteSchemaVersionMismatch { found, expected: SCHEMA_VERSION });
    }
    Ok(())
}

fn initialize(path: &Path) -> Result<(), StoreError> {
    let directory = path.parent().ok_or(StoreError::UnsupportedDatabase)?;
    let staged = tempfile::NamedTempFile::new_in(directory)?;
    {
        let mut connection = Connection::open_with_flags(staged.path(), OPEN_FLAGS)?;
        connection.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute_batch(SCHEMA)?;
        if transaction.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))? != SCHEMA_VERSION {
            return Err(StoreError::UnsupportedDatabase);
        }
        transaction.commit()?;
    }
    staged.as_file().sync_all()?;
    match staged.persist_noclobber(path) {
        Ok(_) => Ok(()),
        // When initialization races, opening the final path verifies the winner.
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error.error.into()),
    }
}

pub(crate) fn require_unarchived(
    transaction: &Transaction<'_>,
    session_id: &str,
) -> Result<(), StoreError> {
    let archived: bool = transaction.query_row(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1)",
        [session_id],
        |row| row.get(0),
    )?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

pub(super) fn require_product_unarchived(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
) -> Result<(), StoreError> {
    let archived: bool = transaction.query_row(
        "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND product_id = ?2)",
        [session_id, product_id],
        |row| row.get(0),
    )?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

/// Called only by the offline CLI while holding the same deployment guard as startup.
pub fn offline_database(path: &Path, upgrade: bool) -> Result<Option<i32>, StoreError> {
    if !path.try_exists()? { return Ok(None); }
    header_version(path)?;
    let source = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let (id, current): (i32, i32) = source.query_row(
        "SELECT application_id, user_version FROM pragma_application_id(), pragma_user_version()",
        [], |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if id != APPLICATION_ID { return Err(StoreError::UnsupportedDatabase); }
    if !upgrade { return Ok(Some(current)); }
    let steps = migration::pending(current, migration::STEPS)?;
    if steps.is_empty() {
        SqliteStore::validate_schema(&source, SCHEMA_VERSION)?;
    } else {
        upgrade_sqlite(path, &source, steps, SCHEMA_VERSION)?;
    }
    Ok(Some(SCHEMA_VERSION))
}

fn upgrade_sqlite(path: &Path, source: &Connection, steps: &[migration::Step], target: i32) -> Result<(), StoreError> {
    let mut writer = Connection::open_with_flags(path, OPEN_FLAGS)?;
    writer.pragma_update(None, "foreign_keys", true)?;
    let tx = writer.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current = tx.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))?;
    if steps.first().map(|s| s.from) != Some(current) { return Err(StoreError::UnsupportedDatabase); }
    let backup = tempfile::Builder::new().prefix(&format!("engine.db.v{current}-backup-"))
        .tempfile_in(path.parent().ok_or(StoreError::UnsupportedDatabase)?)?;
    source.backup("main", backup.path(), rusqlite::backup::NO_PROGRESS)?;
    backup.as_file().sync_all()?;
    backup.keep().map_err(|e| e.error)?;
    for step in steps {
        if step.from == 4 {
            let mut update_card = tx.prepare(step.sqlite)?;
            let mut agents = tx.prepare("SELECT product_id, session_id, agent_id FROM view_agent")?;
            let mut calls = tx.prepare(
                "SELECT run_id, content FROM journal WHERE product_id=? AND session_id=? AND agent_id=?
                 AND type='model.call' AND NOT imported AND run_id IS NOT NULL ORDER BY seq",
            )?;
            let mut rows = agents.query([])?;
            while let Some(row) = rows.next()? {
                let ids: [String; 3] = [row.get(0)?, row.get(1)?, row.get(2)?];
                let mut history_metrics = crate::store::model_metrics::MetricHistory::default();
                let mut history = calls.query(ids.each_ref())?;
                while let Some(call) = history.next()? {
                    history_metrics.replay(&call.get::<_, String>(0)?, &call.get::<_, String>(1)?)?;
                }
                for (run, usage) in history_metrics.runs {
                    update_card.execute(rusqlite::params![usage.to_string(), ids[0], ids[1], ids[2], run])?;
                }
                tx.execute(
                    "UPDATE view_agent SET model_metrics=? WHERE product_id=? AND session_id=? AND agent_id=?",
                    [history_metrics.metrics.encode()?, ids[0].clone(), ids[1].clone(), ids[2].clone()],
                )?;
            }
        } else {
            tx.execute_batch(step.sqlite)?;
        }
        if step.from == 6 {
            let mut owners = tx.prepare(migration::ARCHIVE_AGENTS)?;
            let mut cards = tx.prepare(
                "SELECT seq, payload FROM view_timeline WHERE product_id=? AND session_id=? AND agent_id=?
                 AND kind='context.compaction' ORDER BY seq",
            )?;
            let mut agents = owners.query([])?;
            while let Some(row) = agents.next()? {
                let ids: [String; 3] = [row.get(0)?, row.get(1)?, row.get(2)?];
                let mut directory = crate::store::compaction::CompactionArchiveDirectory::default();
                let mut history = cards.query(ids.each_ref())?;
                while let Some(card) = history.next()? {
                    directory.import_card(card.get(0)?, &card.get::<_, String>(1)?)?;
                }
                tx.execute(
                    "UPDATE view_agent SET compaction_archives=? WHERE product_id=? AND session_id=? AND agent_id=?",
                    rusqlite::params![directory.encode()?, ids[0], ids[1], ids[2]],
                )?;
            }
            tx.execute_batch(migration::DROP_ARCHIVE_INDEX)?;
        }
        tx.pragma_update(None, "user_version", step.from + 1)?;
    }
    SqliteStore::validate_schema(&tx, target)?;
    if tx.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))? != "ok"
        || tx.prepare("PRAGMA foreign_key_check")?.exists([])? {
        return Err(StoreError::UnsupportedDatabase);
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod migration_tests {
    use super::*;
    #[test]
    fn upgrade_preserves_v1_product_bindings_and_requires_explicit_offline_action() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let db = Connection::open(&path).unwrap();
        db.execute_batch(include_str!("../../../tests/support/sqlite_v1_endpoints.sql")).unwrap();
        // A subagent dispatched before the agent name existed (BL-30).
        db.execute_batch("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
            definition_name, task_title, creation_state, status, folded_through, rev, agent_rev, inbox_rev)
            VALUES ('legacy', 'c-legacy', 'registered', 'legacy-main', 'legacy-call', 'reader', 'Legacy',
                    'created', 'idle', 1, 1, 1, 0)").unwrap();
        for (seq, imported, input) in [(1, true, 900), (2, false, 20), (3, false, 30)] {
            let body = serde_json::json!({"outcome":"completed", "usage":{
                "prompt_tokens":input, "cached_tokens":10, "completion_tokens":5
            }}).to_string();
            db.execute("INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id,
                    occurred_at, format_version, content, content_digest, imported)
                VALUES ('registered', 'legacy', 'c-legacy', ?1, 'model.call', ?2, 1, 1, ?3, ?4, ?5)",
                rusqlite::params![seq, format!("r{seq}"), body, crate::store::journal::content_digest(&body), imported]).unwrap();
        }
        db.execute_batch(r#"INSERT INTO view_timeline
            (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,rev,run_id,kind,payload)
            VALUES ('registered','legacy','c-legacy',2,0,'r2',3,1,'r2','run','{"ended_at":1,"outcome":"failed"}'),
                   ('registered','legacy','c-legacy',3,0,'r3',4,1,'r3','run','{"started_at":1}')"#).unwrap();
        drop(db);
        assert!(SqliteStore::open(&path).is_err());
        assert_eq!(offline_database(&path, false).unwrap(), Some(1));
        assert_eq!(offline_database(&path, true).unwrap(), Some(7));
        assert_eq!(offline_database(&path, true).unwrap(), Some(7));
        let db = Connection::open(&path).unwrap();
        let kind: String = db.query_row("SELECT binding_kind FROM device_endpoint_bindings
            WHERE endpoint='dep_v1' AND product_id='registered' AND device_id='v1-device' AND reconnect_digest IS NULL",
            [], |r| r.get(0)).unwrap();
        assert_eq!(kind, "product");
        // BL-30: the column exists, and the older row never declared a name.
        let legacy: Option<String> = db.query_row(
            "SELECT agent_name FROM view_agent WHERE session_id='legacy' AND agent_id='c-legacy'",
            [], |r| r.get(0)).unwrap();
        assert_eq!(legacy, None);
        let raw: String = db.query_row("SELECT model_metrics FROM view_agent WHERE session_id='legacy'",
            [], |r| r.get(0)).unwrap();
        let metrics = crate::store::model_metrics::ModelMetrics::read(Some(&raw)).unwrap();
        assert_eq!(metrics.session.public()["prompt_tokens"], 50);
        assert_eq!(metrics.session.public()["cache_hit_rate"], 0.4);
        assert_eq!(metrics.current(Some("r3"))["prompt_tokens"], 30);
        let card = |run: &str| -> serde_json::Value {
            let payload: String = db.query_row("SELECT payload FROM view_timeline WHERE entry_key=?",
                [run], |row| row.get(0)).unwrap();
            serde_json::from_str(&payload).unwrap()
        };
        assert_eq!(card("r2")["usage"]["prompt_tokens"], 20);
        assert_eq!(card("r2")["usage"]["cache_hit_rate"], 0.5);
        assert_eq!(card("r2")["outcome"], "failed");
        assert!(card("r3").get("usage").is_none());
    }

    // @scenario subagent-agent-name@a589833aba8352e3
    // @proves BL-30 SA-02 DB-04
    #[test]
    fn a_v2_database_without_the_agent_name_is_refused_until_the_offline_upgrade() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let db = Connection::open(&path).unwrap();
        db.execute_batch("ALTER TABLE view_agent DROP COLUMN compaction_archives; ALTER TABLE view_agent DROP COLUMN model_metrics; ALTER TABLE view_agent DROP COLUMN agent_name; PRAGMA user_version = 2").unwrap();
        // The identity check names the column: a database at the right number but
        // without it is refused rather than failing on the first child write.
        assert!(SqliteStore::open(&path).is_err());
        assert_eq!(offline_database(&path, false).unwrap(), Some(2));
        assert_eq!(offline_database(&path, true).unwrap(), Some(7));
        assert!(SqliteStore::open(&path).is_ok());
    }

    // @scenario compaction-archive-directory@6f498b67eb099e9d
    // @proves DB-04 CP-20
    #[test]
    fn upgrading_v6_rebuilds_only_the_owners_archives_and_invalidates_shared_usage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let db = Connection::open(&path).unwrap();
        db.execute_batch(r#"
            ALTER TABLE view_agent DROP COLUMN compaction_archives;
            PRAGMA user_version = 6;
            CREATE INDEX view_timeline_compaction ON view_timeline (product_id,session_id,seq)
                WHERE kind='context.compaction';
        "#).unwrap();
        db.execute_batch(include_str!("../../../tests/support/legacy_compaction_cards.sql")).unwrap();
        drop(db);
        assert!(SqliteStore::open(&path).is_err());
        assert_eq!(offline_database(&path, true).unwrap(), Some(7));
        let db = Connection::open(&path).unwrap();
        assert!(!db.prepare("SELECT 1 FROM sqlite_schema WHERE name='view_timeline_compaction'")
            .unwrap().exists([]).unwrap());
        let state = |agent| db.query_row(
            "SELECT compaction_archives,context_used,context_archive_seq FROM view_agent WHERE agent_id=?",
            [agent], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, i64>(2)?)),
        ).unwrap();
        assert_eq!(state("main"), (None, None, 0));
        assert_eq!(state("other"), (None, Some(102), 0));
        let (raw, used, seq) = state("child");
        assert_eq!((used, seq), (None, 0));
        let local = crate::store::compaction::CompactionArchiveDirectory::read(raw.as_deref(), seq, 50).unwrap();
        assert_eq!(local.latest_seq, 7);
        assert_eq!(local.entries[0].archive_name, "Child");
    }

    #[test]
    fn offline_upgrade_backs_up_and_rolls_back_the_whole_chain() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "user_version", 1).unwrap();
        db.execute_batch("CREATE TABLE fixture(v INTEGER); INSERT INTO fixture VALUES (7)").unwrap();
        let value = |db: &Connection| db.query_row("SELECT v FROM fixture", [], |r| r.get::<_, i32>(0)).unwrap();
        let step = |from, sqlite| migration::Step { from, sqlite, postgres: "SELECT 1", mysql: "SELECT 1" };
        let first = || step(1, "UPDATE fixture SET v = 8");
        assert!(upgrade_sqlite(&path, &db, &[first(), step(2, "invalid SQL")], 3).is_err());
        assert_eq!(value(&db), 7);
        assert_eq!(header_version(&path).unwrap(), 1);
        upgrade_sqlite(&path, &db, &[first()], 2).unwrap();
        assert_eq!(value(&db), 8);
        assert_eq!(header_version(&path).unwrap(), 2);
        let backups = dir.path().read_dir().unwrap().map(|e| e.unwrap().path())
            .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("engine.db.v1-backup-")).collect::<Vec<_>>();
        assert_eq!(backups.len(), 2);
        for backup in backups {
            assert_eq!(header_version(&backup).unwrap(), 1);
            assert_eq!(value(&Connection::open(backup).unwrap()), 7);
        }
    }
}
