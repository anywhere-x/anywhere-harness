//! Opt-in journal read probe for isolated SQLite HTTP tests.

use std::{fs::OpenOptions, io::Write, path::Path, sync::{Arc, Mutex}};

use rusqlite::{
    Connection,
    hooks::{AuthAction, AuthContext, Authorization},
    trace::{TraceEvent, TraceEventCodes},
};

use crate::store::StoreError;

#[derive(Default)]
struct StatementAccess {
    journal: bool,
    journal_insert: bool,
    select: bool,
    counter_failed: bool,
}

pub(super) fn attach(mut connection: Connection, database: &Path) -> Result<Connection, StoreError> {
    let Some(path) = std::env::var_os("ANYWHERE_TEST_SQLITE_JOURNAL_READS") else {
        super::super::health::statement_counts::attach(&mut connection)?;
        return Ok(connection);
    };
    let path = Path::new(&path);
    if !path.is_absolute() || path.parent() != database.parent() || path == database {
        return Err(std::io::Error::other("SQLite journal probe must be beside the fixture database").into());
    }
    attach_counter(connection, path)
}

fn attach_counter(mut connection: Connection, path: &Path) -> Result<Connection, StoreError> {
    // Compile ambiguous statements against the same empty schema. Never
    // query the busy fixture connection recursively or expand bind values.
    let planner = Connection::open_in_memory()?;
    planner.execute_batch(super::SCHEMA)?;
    let mut counts = OpenOptions::new().append(true).open(path)?;
    // The authorizer runs at prepare time. Prepare each execution so a warm
    // statement compiled before a test's counter baseline cannot evade it.
    connection.set_prepared_statement_cache_capacity(0);
    let access = Arc::new(Mutex::new(StatementAccess::default()));
    let prepared = access.clone();
    connection.authorizer(Some(move |context: AuthContext<'_>| {
        let mut prepared = prepared.lock().unwrap();
        // These two triggers only use the row supplied by the write.
        if !matches!(context.accessor, Some("journal_record_run_source_identity" | "journal_remove_run_source_identity")) {
            match context.action {
                AuthAction::Read { table_name: "journal", .. } => prepared.journal = true,
                AuthAction::Insert { table_name: "journal" } => prepared.journal_insert = true,
                AuthAction::Select => prepared.select = true,
                _ => {}
            }
        }
        if prepared.counter_failed { Authorization::Deny } else { Authorization::Allow }
    }))?;
    connection.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(move |event: TraceEvent<'_>| {
        if let TraceEvent::Profile(statement, _) = event {
            let mut access = access.lock().unwrap();
            // SQLite reports a SELECT for multi-row VALUES and journal column
            // accesses for the conflict target. Neither reads journal rows.
            // A real INSERT ... SELECT or nested subquery still counts. If the
            // statement cannot be explained, count the possible read.
            let read = access.journal && (!access.journal_insert || (access.select
                && opens_journal_cursor(&planner, &statement.sql()).unwrap_or(true)));
            let counter_failed = access.counter_failed || (read && counts.write_all(b"1\n").is_err());
            *access = StatementAccess { counter_failed, ..StatementAccess::default() };
        }
    }))?;
    Ok(connection)
}

fn opens_journal_cursor(planner: &Connection, sql: &str) -> rusqlite::Result<bool> {
    let mut explain = planner.prepare(&format!("EXPLAIN {sql}"))?;
    let mut program = explain.raw_query();
    while let Some(instruction) = program.next()? {
        let opcode = instruction.get_ref(1)?.as_str()?;
        // A trigger can read another table (e.g. compaction_receipt).
        // P2 identifies the table or index root page, P3 the database.
        if matches!(opcode, "OpenRead" | "ReopenIdx") {
            let page: i64 = instruction.get(3)?;
            let database: i64 = instruction.get(4)?;
            if database != 0 || planner.query_row(
                "SELECT tbl_name = 'journal' FROM sqlite_schema WHERE rootpage = ?1",
                [page], |row| row.get::<_, bool>(0),
            )? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

#[cfg(test)]
#[path = "journal_read_meter_tests.rs"]
mod tests;
