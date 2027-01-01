//! Statement totals for one database, rejected when the shared cache moves.
//!
//! `pg_stat_statements` is one cache for the whole server. Evicting an entry
//! or resetting statistics makes a later sum smaller than the previous
//! snapshot. These tests assert an upper bound, so a smaller sum would pass
//! for the wrong reason. A window whose `dealloc` or `stats_reset` changed
//! fails outright. The returned totals are raw sums, and a sum that went
//! backwards is also a failure, so snapshot subtraction does not overflow.
//!
//! `MEASURED_STATEMENT_ENTRY_PEAK` is one contract run after each fixture has
//! dropped its private database. `REQUIRED_PG_STAT_STATEMENTS_MAX` is twice
//! that peak, rounded up.

// `#![allow(dead_code)]`: this module is mounted by `#[path]` from more than
// forty test targets (and, under `database-contract-tests`, from inside `src/`),
// and each target uses only the subset of helpers its own case needs — one
// reads totals, another only isolates and drops a database — so every mount
// would otherwise warn about the helpers it never calls. Same precedent as
// `support/delivery_candidate_scenario.rs`.
#![allow(dead_code)]

use std::{sync::atomic::{AtomicBool, Ordering}, time::Duration};

use sqlx_core::{connection::Connection, query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgConnection};

/// Peak live rows in `pg_stat_statements` during one full engine-store contract
/// run (`--features database-contract-tests -- --skip mysql`, 8 threads) on
/// 2026-12-08, after fixtures reset their own database's rows on the way out.
/// Sampled while `pg_stat_statements.max` was 100000 and `dealloc` stayed 0.
pub const MEASURED_STATEMENT_ENTRY_PEAK: i64 = 1306;

/// Minimum `pg_stat_statements.max`.
///
/// One contract run peaks at [`MEASURED_STATEMENT_ENTRY_PEAK`] (1306). Twice
/// that is 2612; 3000 is that value rounded up. Five consecutive runs on the
/// same server ended at 138, 152, 166, 180 and 194 rows, so the cache no
/// longer grows by a full run each time.
pub const REQUIRED_PG_STAT_STATEMENTS_MAX: i64 = 3000;

static CAPACITY_CHECKED: AtomicBool = AtomicBool::new(false);

pub async fn require_statement_capacity(conn: &mut PgConnection) {
    if CAPACITY_CHECKED.load(Ordering::Relaxed) {
        return;
    }
    let max = match query_scalar::<_, i64>(
        "SELECT current_setting('pg_stat_statements.max')::bigint",
    )
    .fetch_one(&mut *conn)
    .await
    {
        Ok(max) => max,
        Err(_) => panic!(
            "pg_stat_statements 未预加载：启动实例需要 -c shared_preload_libraries=pg_stat_statements"
        ),
    };
    if max < REQUIRED_PG_STAT_STATEMENTS_MAX {
        panic!(
            "pg_stat_statements.max 为 {max}，低于目录读计数要求的 {REQUIRED_PG_STAT_STATEMENTS_MAX}（单轮峰值 {MEASURED_STATEMENT_ENTRY_PEAK}，2 倍向上取整为 {REQUIRED_PG_STAT_STATEMENTS_MAX}）。请增大 pg_stat_statements.max"
        );
    }
    CAPACITY_CHECKED.store(true, Ordering::Relaxed);
}

pub async fn monotonic_total(
    conn: &mut PgConnection,
    slot: &str,
    value_sql: &str,
    match_sql: &str,
) -> u64 {
    require_statement_capacity(conn).await;
    assert!(
        slot.bytes().all(|byte| byte.is_ascii_lowercase() || byte == b'_'),
        "statement meter name must be a lowercase identifier"
    );
    assert!(
        !value_sql.contains(';') && !match_sql.contains(';'),
        "statement meter fragments must be single expressions"
    );
    execute(
        conn,
        "CREATE TABLE IF NOT EXISTS fixture_pgss_window (
            slot text PRIMARY KEY,
            total bigint NOT NULL,
            dealloc bigint NOT NULL,
            stats_reset text NOT NULL
         )",
    )
    .await;
    let current = statement_sum(conn, value_sql, match_sql).await;
    let (dealloc, stats_reset) = statement_info(conn).await;
    let previous: Option<(i64, i64, String)> = query_as(
        "SELECT total, dealloc, stats_reset FROM fixture_pgss_window WHERE slot = $1",
    )
    .bind(slot)
    .fetch_optional(&mut *conn)
    .await
    .expect("statement window baseline failed");
    if let Some((total, seen_dealloc, seen_reset)) = previous {
        if dealloc > seen_dealloc {
            panic!(
                "计数失效：pg_stat_statements 发生淘汰，需增大 pg_stat_statements.max"
            );
        }
        if stats_reset != seen_reset {
            panic!("计数失效：pg_stat_statements 被重置，本窗口的读计数不能再用");
        }
        if current < total {
            panic!("计数失效：本库语句计数变小，快照差值不能计算");
        }
    }
    query(
        "INSERT INTO fixture_pgss_window (slot, total, dealloc, stats_reset)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (slot) DO UPDATE
         SET total = EXCLUDED.total, dealloc = EXCLUDED.dealloc, stats_reset = EXCLUDED.stats_reset",
    )
    .bind(slot)
    .bind(current)
    .bind(dealloc)
    .bind(&stats_reset)
    .execute(&mut *conn)
    .await
    .expect("statement window baseline update failed");
    u64::try_from(current).expect("statement total moved backwards")
}

async fn statement_sum(conn: &mut PgConnection, value_sql: &str, match_sql: &str) -> i64 {
    let sql = format!(
        "SELECT coalesce(sum(({value_sql})::bigint), 0)::bigint
         FROM pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND toplevel
           AND ({match_sql})
           AND query NOT LIKE '%pg_stat_statements%'
           AND query NOT LIKE '%fixture_pgss_%'"
    );
    fetch_one(conn, &sql).await
}

async fn statement_info(conn: &mut PgConnection) -> (i64, String) {
    tokio::time::timeout(
        Duration::from_secs(10),
        query_as(
            "SELECT dealloc::bigint, coalesce(stats_reset::text, '')
             FROM pg_stat_statements_info",
        )
        .fetch_one(&mut *conn),
    )
    .await
    .expect("pg_stat_statements_info timed out")
    .expect("pg_stat_statements_info failed")
}

/// Rows written to `view_process_directory`, counted by a trigger in this database.
#[allow(dead_code)]
pub async fn triggered_directory_writes(conn: &mut PgConnection) -> u64 {
    execute(
        conn,
        "CREATE TABLE IF NOT EXISTS fixture_directory_write_count (n bigint NOT NULL)",
    )
    .await;
    execute(
        conn,
        "INSERT INTO fixture_directory_write_count
         SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM fixture_directory_write_count)",
    )
    .await;
    execute(
        conn,
        "CREATE OR REPLACE FUNCTION fixture_count_directory_write() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             UPDATE fixture_directory_write_count SET n = n + 1;
             RETURN NULL;
         END;
         $$",
    )
    .await;
    execute(
        conn,
        "DROP TRIGGER IF EXISTS fixture_count_directory_write ON view_process_directory",
    )
    .await;
    execute(
        conn,
        "CREATE TRIGGER fixture_count_directory_write
         AFTER INSERT OR UPDATE OR DELETE ON view_process_directory
         FOR EACH ROW EXECUTE FUNCTION fixture_count_directory_write()",
    )
    .await;
    let counted: i64 = fetch_one(conn, "SELECT n::bigint FROM fixture_directory_write_count").await;
    u64::try_from(counted).expect("directory write count moved backwards")
}

/// Drop a disposable database and forget its statement-cache rows.
///
/// Rows are keyed by database id and survive `DROP DATABASE`. Call this only
/// after the test task has finished: a per-database reset does not change
/// `stats_reset` or `dealloc`, and it does not change any other database's
/// sums. Missing `pg_stat_statements` skips the forget step.
/// Drops the named database when this value goes out of scope, including when
/// the test panics. The cleanup opens its own connection, so it can run after
/// the fixture's connections have been dropped.
pub struct StatementDatabaseGuard {
    url: String,
    name: String,
}

impl StatementDatabaseGuard {
    pub fn new(url: impl Into<String>, name: impl Into<String>) -> Self {
        Self { url: url.into(), name: name.into() }
    }
}

impl Drop for StatementDatabaseGuard {
    fn drop(&mut self) {
        let url = std::mem::take(&mut self.url);
        let name = std::mem::take(&mut self.name);
        if name.is_empty() {
            return;
        }
        if let Ok(handle) = std::thread::Builder::new().name("pg-stat-cleanup".into()).spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("statement cleanup runtime");
            runtime.block_on(async move {
                let Ok(mut admin) = PgConnection::connect(&url).await else {
                    return;
                };
                let _ = drop_database_result(&mut admin, &name, true).await;
            });
        }) {
            let _ = handle.join();
        }
    }
}

/// Create a disposable database and a schema of the same name.
///
/// The provider's advisory locks are named with that schema. A private
/// database whose schema is `public` would share those lock keys with every
/// other such database. Statement rows still belong to this database id, so
/// dropping the database removes them.
pub async fn isolate_database(
    admin: &mut PgConnection,
    options: &PgConnectOptions,
    name: &str,
) -> PgConnectOptions {
    assert!(
        !name.is_empty()
            && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
        "disposable database name must be an identifier"
    );
    query(&format!("CREATE DATABASE {name}"))
        .execute(&mut *admin)
        .await
        .expect("create disposable database");
    let scoped = options.clone().database(name);
    let mut created = PgConnection::connect_with(&scoped)
        .await
        .expect("connect disposable database");
    query(&format!("CREATE SCHEMA {name}"))
        .execute(&mut created)
        .await
        .expect("create disposable schema");
    // `public` stays on the path so `pg_stat_statements` is visible. The
    // fixture schema is first, so current_schema() — and the provider's lock
    // keys — stay this database's own name.
    let path = format!("{name},public");
    scoped.options([("search_path", path.as_str())])
}

pub async fn drop_database(admin: &mut PgConnection, name: &str, force: bool) {
    drop_database_result(admin, name, force)
        .await
        .expect("drop disposable database");
}

async fn drop_database_result(
    admin: &mut PgConnection,
    name: &str,
    force: bool,
) -> Result<(), sqlx_core::Error> {
    assert!(
        !name.is_empty()
            && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
        "disposable database name must be an identifier"
    );
    let oid: Option<i64> = query_scalar(
        "SELECT oid::bigint FROM pg_catalog.pg_database WHERE datname = $1",
    )
    .bind(name)
    .fetch_optional(&mut *admin)
    .await
    .ok()
    .flatten();
    let drop_sql = if force {
        format!("DROP DATABASE {name} WITH (FORCE)")
    } else {
        format!("DROP DATABASE {name}")
    };
    let dropped = query(&drop_sql).execute(&mut *admin).await;
    if let Some(oid) = oid {
        forget_statements(admin, oid).await;
    }
    // CREATE/DROP DATABASE are recorded on the admin database, under a query
    // text that contains this database's name. Removing those two query ids
    // does not change `stats_reset`, `dealloc`, or any other database's sums.
    forget_query_text(admin, &format!("CREATE DATABASE {name}")).await;
    forget_query_text(admin, &drop_sql).await;
    dropped.map(|_| ())
}

async fn forget_statements(admin: &mut PgConnection, oid: i64) {
    let installed: bool = query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM pg_catalog.pg_proc
            WHERE proname = 'pg_stat_statements_reset'
         )",
    )
    .fetch_one(&mut *admin)
    .await
    .unwrap_or(false);
    if !installed {
        if query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            .execute(&mut *admin)
            .await
            .is_err()
        {
            return;
        }
    }
    let _ = query("SELECT public.pg_stat_statements_reset(0, $1::oid, 0)")
        .bind(oid)
        .execute(&mut *admin)
        .await;
}

async fn forget_query_text(admin: &mut PgConnection, sql: &str) {
    let found: Vec<(i64, i64)> = match query_as(
        "SELECT dbid::bigint, queryid FROM pg_stat_statements WHERE query = $1",
    )
    .bind(sql)
    .fetch_all(&mut *admin)
    .await
    {
        Ok(found) => found,
        Err(_) => return,
    };
    for (dbid, queryid) in found {
        let _ = query("SELECT public.pg_stat_statements_reset(0, $1::oid, $2)")
            .bind(dbid)
            .bind(queryid)
            .execute(&mut *admin)
            .await;
    }
}

async fn execute(conn: &mut PgConnection, sql: &str) {
    tokio::time::timeout(Duration::from_secs(10), query(sql).execute(&mut *conn))
        .await
        .expect("statement meter setup timed out")
        .expect("statement meter setup failed");
}

async fn fetch_one(conn: &mut PgConnection, sql: &str) -> i64 {
    tokio::time::timeout(Duration::from_secs(10), query_scalar(sql).fetch_one(&mut *conn))
        .await
        .expect("statement meter sample timed out")
        .expect("statement meter sample failed")
}
