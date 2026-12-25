use std::{env, future::Future, num::NonZeroU32, time::Duration};

#[path = "../../../engine-store/tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider},
    store::ProductStore,
};
use serde_json::{Value, json};
use sqlx_core::{
    Url,
    connection::{ConnectOptions, Connection},
    error::Error as SqlxError,
    executor::Executor,
    query::query,
    query_as::query_as,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::timeout;

const SQL_BUDGET: Duration = Duration::from_secs(5);
const POOL_SIZE: NonZeroU32 = NonZeroU32::new(4).unwrap();

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Postgres,
    Mysql,
}

impl Kind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Mysql => "mysql",
        }
    }
}

pub(super) struct Database {
    admin: ConnectionKind,
    name: String,
    pub(super) scoped: Scoped,
}

#[derive(Clone)]
pub(super) struct Scoped {
    kind: Kind,
    pub(super) dsn: String,
    schema: Option<String>,
    measured: bool,
}

impl Database {
    pub(super) async fn provision(kind: Kind) -> Self {
        Self::provision_scope(kind, false).await
    }

    pub(super) async fn provision_measured(kind: Kind) -> Self {
        Self::provision_scope(kind, true).await
    }

    async fn provision_scope(kind: Kind, measured: bool) -> Self {
        let variable = match kind {
            Kind::Postgres => "ANYWHERE_TEST_POSTGRES_URL",
            Kind::Mysql => "ANYWHERE_TEST_MYSQL_URL",
        };
        let raw = env::var(variable)
            .unwrap_or_else(|_| panic!("set {variable} to a dedicated test server"));
        let mut url = Url::parse(&raw).unwrap_or_else(|_| panic!("invalid {variable}"));
        let valid_scheme = match kind {
            Kind::Postgres => matches!(url.scheme(), "postgres" | "postgresql"),
            Kind::Mysql => url.scheme() == "mysql",
        };
        assert!(valid_scheme && url.host_str() == Some("127.0.0.1"));
        assert!(url.port().is_some_and(|port| port > 0));
        // Only a TCP endpoint can be used. SQLx/libpq query options can override URL routing.
        assert!(
            url.fragment().is_none()
                && url
                    .query_pairs()
                    .all(|(name, _)| matches!(name.as_ref(), "sslmode" | "ssl-mode")),
            "fixture DSN has unsupported query options"
        );
        let mut admin = ConnectionKind::connect(kind, url.as_str(), None).await;
        let name = format!("cluster_process_{:032x}", rand::random::<u128>());
        let schema = match kind {
            Kind::Postgres if measured => {
                admin.execute(&format!("CREATE DATABASE {name}"), "create disposable metered database").await;
                url.set_path(&format!("/{name}"));
                Some("public".into())
            }
            Kind::Postgres => {
                admin
                    .execute(
                        &format!("CREATE SCHEMA {name}"),
                        "create disposable test schema",
                    )
                    .await;
                Some(name.clone())
            }
            Kind::Mysql => {
                admin
                    .execute(
                        &format!("CREATE DATABASE {name}"),
                        "create disposable test database",
                    )
                    .await;
                url.set_path(&format!("/{name}"));
                None
            }
        };
        Self {
            admin,
            name,
            scoped: Scoped {
                kind,
                schema,
                dsn: url.into(),
                measured,
            },
        }
    }

    pub(super) async fn clean(mut self) {
        if matches!(self.scoped.kind, Kind::Postgres) && self.scoped.measured {
            let ConnectionKind::Postgres(conn) = &mut self.admin else {
                panic!("metered PostgreSQL fixture is not a PostgreSQL connection");
            };
            pg_statement_counts::drop_database(conn, &self.name, true).await;
            return;
        }
        let sql = match self.scoped.kind {
            Kind::Postgres => format!("DROP SCHEMA {} CASCADE", self.name),
            Kind::Mysql => format!("DROP DATABASE {}", self.name),
        };
        self.admin.execute(&sql, "drop owned SQL namespace").await;
    }
}

impl Scoped {
    pub(super) fn config(&self) -> Value {
        let mut config = json!({ "dsn": "${CLUSTER_FIXTURE_SQL_DSN}", "min_pool_size": 1, "max_pool_size": POOL_SIZE.get() });
        if let Some(schema) = &self.schema {
            config["schema"] = json!(schema);
        }
        json!({ "type": self.kind.name(), "config": config })
    }

    pub(super) async fn seed_product(&self, id: &str, public_key: &str) {
        match self.kind {
            Kind::Postgres => {
                let store = PostgresProvider::connect_dsn(
                    &self.dsn,
                    self.schema.as_deref().unwrap(),
                    POOL_SIZE,
                    SQL_BUDGET,
                )
                .await
                .expect("connect PostgreSQL fixture Store");
                store
                    .initialize_schema()
                    .await
                    .expect("initialize PostgreSQL fixture schema");
                put_product(&store, id, public_key).await;
            }
            Kind::Mysql => {
                let store = MysqlProvider::connect_dsn(&self.dsn, POOL_SIZE, SQL_BUDGET)
                    .await
                    .expect("connect MySQL fixture Store");
                store
                    .initialize_schema()
                    .await
                    .expect("initialize MySQL fixture database");
                put_product(&store, id, public_key).await;
            }
        }
    }

    pub(super) async fn observe(&self) -> Observer {
        Observer(ConnectionKind::connect(self.kind, &self.dsn, self.schema.as_deref()).await)
    }

    /// Call once after the real Store has initialized this fixture's tables.
    pub(super) async fn observe_metrics(&self) -> Observer {
        assert!(self.measured, "SQL metrics require a dedicated database");
        let mut observer = self.observe().await;
        match &mut observer.0 {
            ConnectionKind::Postgres(conn) => {
                sql(conn.execute(raw_sql(
                    "CREATE EXTENSION pg_stat_statements WITH SCHEMA public;
                     CREATE TABLE fixture_projection_writes (relation text NOT NULL);
                     CREATE FUNCTION fixture_record_projection_write() RETURNS trigger LANGUAGE plpgsql AS $$
                     BEGIN
                         INSERT INTO public.fixture_projection_writes VALUES (TG_TABLE_NAME);
                         RETURN NULL;
                     END;
                     $$;
                     CREATE TRIGGER fixture_count_view_agent_writes
                         AFTER INSERT OR UPDATE OR DELETE ON view_agent
                         FOR EACH ROW EXECUTE FUNCTION fixture_record_projection_write();
                     CREATE TRIGGER fixture_count_process_directory_writes
                         AFTER INSERT OR UPDATE OR DELETE ON view_process_directory
                         FOR EACH ROW EXECUTE FUNCTION fixture_record_projection_write();",
                )), "enable PostgreSQL long-session metrics").await;
            }
            ConnectionKind::Mysql(conn) => {
                let (enabled, instrumented): (bool, bool) = sql(query_as(
                    "SELECT @@performance_schema, EXISTS (
                         SELECT 1 FROM performance_schema.setup_instruments
                         WHERE NAME = 'wait/io/table/sql/handler' AND ENABLED = 'YES')",
                ).fetch_one(conn), "check MySQL long-session metrics").await;
                assert!(enabled && instrumented, "MySQL table statistics must be enabled");
            }
        }
        observer
    }
}

async fn put_product(store: &impl ProductStore, id: &str, public_key: &str) {
    let record = store
        .product_put(id, "Cluster contract fixture", public_key)
        .await
        .expect("seed product with the real Store");
    assert_eq!(
        (record.product_auth_version, record.product_key_version),
        (1, 1)
    );
}

enum ConnectionKind {
    Postgres(PgConnection),
    Mysql(MySqlConnection),
}

impl ConnectionKind {
    async fn connect(kind: Kind, dsn: &str, schema: Option<&str>) -> Self {
        match kind {
            Kind::Postgres => {
                let options: PgConnectOptions = dsn
                    .parse()
                    .unwrap_or_else(|_| panic!("invalid PostgreSQL fixture DSN"));
                // Validate the final parsed address too: SQLx also processes PGHOST and PGHOSTADDR.
                assert_eq!(options.get_host(), "127.0.0.1");
                assert!(options.get_socket().is_none());
                let mut options = options.disable_statement_logging();
                if let Some(schema) = schema {
                    options = options.options([("search_path", schema)]);
                }
                Self::Postgres(
                    sql(
                        PgConnection::connect_with(&options),
                        "connect PostgreSQL SQL fixture",
                    )
                    .await,
                )
            }
            Kind::Mysql => {
                let options: MySqlConnectOptions = dsn
                    .parse()
                    .unwrap_or_else(|_| panic!("invalid MySQL fixture DSN"));
                Self::Mysql(
                    sql(
                        MySqlConnection::connect_with(&options.disable_statement_logging()),
                        "connect MySQL SQL fixture",
                    )
                    .await,
                )
            }
        }
    }

    async fn execute(&mut self, statement: &str, action: &str) {
        match self {
            Self::Postgres(conn) => {
                sql(query(statement).execute(conn), action).await;
            }
            Self::Mysql(conn) => {
                sql(query(statement).execute(conn), action).await;
            }
        }
    }
}

async fn sql<T>(operation: impl Future<Output = Result<T, SqlxError>>, action: &str) -> T {
    timeout(SQL_BUDGET, operation)
        .await
        .unwrap_or_else(|_| panic!("{action} timed out"))
        .unwrap_or_else(|error| {
            let code = error.as_database_error().and_then(|error| error.code());
            panic!("{action}: {}", code.as_deref().unwrap_or("driver error"));
        })
}

pub(super) struct Observer(ConnectionKind);

/// PostgreSQL reads are statement calls for the journal and statement buffer
/// accesses for each view. MySQL reads are handler operations on the named table.
/// Writes count row operations in both providers, including repeated writes to a row.
#[derive(Debug)]
pub(super) struct LongSessionMetrics {
    pub(super) journal_reads: u64,
    pub(super) process_directory_reads: u64,
    pub(super) process_directory_writes: u64,
    pub(super) agent_directory_reads: u64,
    pub(super) agent_directory_writes: u64,
}

pub(super) struct Fact {
    pub(super) seq: i64,
    pub(super) kind: String,
    pub(super) run_id: Option<String>,
    pub(super) occurred_at: f64,
    pub(super) content: Value,
}

pub(super) struct Lease {
    pub(super) holder: String,
    pub(super) token: String,
    pub(super) expires_at: f64,
}

impl Lease {
    pub(super) fn same_owner(&self, other: &Self) -> bool {
        self.holder == other.holder && self.token == other.token
    }
}

impl Observer {
    const AGENT_READS: &str =
        r"query ~* '^\s*(select|with)\s' AND query ~* '\m(from|join)\s+(only\s+)?(public\.)?view_agent\M'";

    pub(super) async fn reject_process_directory_updates(&mut self, reject: bool) {
        const DROP: &str = "DROP TRIGGER fixture_reject_process_directory_update";
        let statement = match (&self.0, reject) {
            (ConnectionKind::Postgres(_), true) =>
                "CREATE FUNCTION fixture_reject_process_directory_update() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN RAISE EXCEPTION 'fixture process directory write failure'; END;
                 $$;
                 CREATE TRIGGER fixture_reject_process_directory_update
                 BEFORE UPDATE ON view_process_directory FOR EACH ROW
                 EXECUTE FUNCTION fixture_reject_process_directory_update()",
            (ConnectionKind::Postgres(_), false) =>
                "DROP TRIGGER fixture_reject_process_directory_update ON view_process_directory;
                 DROP FUNCTION fixture_reject_process_directory_update()",
            (ConnectionKind::Mysql(_), true) =>
                "CREATE TRIGGER fixture_reject_process_directory_update
                 BEFORE UPDATE ON view_process_directory FOR EACH ROW
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture process directory write failure'",
            (ConnectionKind::Mysql(_), false) => DROP,
        };
        let action = "configure isolated process directory rollback fixture";
        match &mut self.0 {
            ConnectionKind::Postgres(conn) => {
                sql(conn.execute(raw_sql(statement)), action).await;
            }
            ConnectionKind::Mysql(conn) => {
                sql(conn.execute(raw_sql(statement)), action).await;
            }
        }
    }

    /// Snapshot counters for the current fixture database. Read diagnostic
    /// journal facts outside the measured window, or after its final snapshot.
    pub(super) async fn long_session_metrics(&mut self) -> LongSessionMetrics {
        self.long_session_metrics_for(None).await
    }

    /// Count the child page while the node's background work stays online.
    pub(super) async fn child_page_metrics(&mut self) -> LongSessionMetrics {
        // The process registered by the earlier Run is already being polled.
        // PostgreSQL statement counters include its config lookup and both
        // scheduler patrol queries in the same database. Keep all other
        // statements against view_agent in the page budget.
        const PROCESS_POLL: &str = r"^\s*select\s+[^()]*\sfrom\s+background_process\s+as\s+b\s+join\s+view_agent\s+as\s+a\s+using\s*\(\s*product_id,\s*session_id,\s*agent_id\s*\)";
        const EXPIRED_PATROL: &str = r"^\s*select\s+[^()]*\sfrom\s+lease\s+as\s+l\s+cross\s+join\s+lateral\M";
        const UNLEASED_PATROL: &str = r"^\s*with\s+candidates\s+as\s+materialized\s*\(";
        let matching = format!(
            r"{} AND NOT (
                query ~* '{PROCESS_POLL}'
                OR (query ~* '{EXPIRED_PATROL}' AND query ~* '\morder\s+by\s+l\.expires_at\M')
                OR (query ~* '{UNLEASED_PATROL}' AND query ~* '\mfrom\s+inbox\s+as\s+i\s+where\s+i\.wake\M'
                    AND query ~* '\mfrom\s+candidates\s+order\s+by\s+session_id,\s*agent_id,\s*product_id')
            )",
            Self::AGENT_READS,
        );
        self.long_session_metrics_for(Some(("cluster_child_page_buffers", &matching))).await
    }

    async fn long_session_metrics_for(
        &mut self,
        agent_counter: Option<(&str, &str)>,
    ) -> LongSessionMetrics {
        match &mut self.0 {
            ConnectionKind::Postgres(conn) => {
                let journal_reads = pg_statement_counts::monotonic_total(
                    conn,
                    "cluster_journal_calls",
                    "calls",
                    r"query ~* '^\s*(select|with)\s' AND query ~* '\m(from|join)\s+(only\s+)?(public\.)?journal\M'",
                ).await;
                let process_directory_reads = pg_statement_counts::monotonic_total(
                    conn,
                    "cluster_process_buffers",
                    "shared_blks_hit + shared_blks_read",
                    r"query ~* '^\s*(select|with)\s' AND query ~* '\m(from|join)\s+(only\s+)?(public\.)?view_process_directory\M'",
                ).await;
                let (slot, matching) = agent_counter.unwrap_or((
                    "cluster_agent_buffers",
                    Self::AGENT_READS,
                ));
                let agent_directory_reads = pg_statement_counts::monotonic_total(
                    conn, slot, "shared_blks_hit + shared_blks_read", matching,
                ).await;
                let (process_directory_writes, agent_directory_writes): (i64, i64) = sql(query_as(
                    "SELECT count(*) FILTER (WHERE relation = 'view_process_directory')::bigint,
                            count(*) FILTER (WHERE relation = 'view_agent')::bigint
                     FROM public.fixture_projection_writes",
                ).fetch_one(conn), "read PostgreSQL projection write counts").await;
                LongSessionMetrics {
                    journal_reads,
                    process_directory_reads,
                    process_directory_writes: process_directory_writes.try_into().unwrap(),
                    agent_directory_reads,
                    agent_directory_writes: agent_directory_writes.try_into().unwrap(),
                }
            }
            ConnectionKind::Mysql(conn) => {
                let (journal_reads, process_directory_reads, process_directory_writes,
                    agent_directory_reads, agent_directory_writes): (u64, u64, u64, u64, u64) = sql(query_as(
                    "SELECT
                         CAST(COALESCE(SUM(CASE WHEN OBJECT_NAME = 'journal' THEN COUNT_READ END), 0) AS UNSIGNED),
                         CAST(COALESCE(SUM(CASE WHEN OBJECT_NAME = 'view_process_directory' THEN COUNT_READ END), 0) AS UNSIGNED),
                         CAST(COALESCE(SUM(CASE WHEN OBJECT_NAME = 'view_process_directory' THEN COUNT_WRITE END), 0) AS UNSIGNED),
                         CAST(COALESCE(SUM(CASE WHEN OBJECT_NAME = 'view_agent' THEN COUNT_READ END), 0) AS UNSIGNED),
                         CAST(COALESCE(SUM(CASE WHEN OBJECT_NAME = 'view_agent' THEN COUNT_WRITE END), 0) AS UNSIGNED)
                     FROM performance_schema.table_io_waits_summary_by_table
                     WHERE OBJECT_SCHEMA = DATABASE()
                       AND OBJECT_NAME IN ('journal', 'view_process_directory', 'view_agent')",
                ).fetch_one(conn), "read MySQL long-session metrics").await;
                LongSessionMetrics { journal_reads, process_directory_reads, process_directory_writes,
                    agent_directory_reads, agent_directory_writes }
            }
        }
    }

    pub(super) async fn seed_cold_process_history(
        &mut self,
        product: &str,
        session: &str,
        agent: &str,
        first: i32,
        last: i32,
    ) {
        let columns = "product_id, session_id, agent_id, process_id, device_id, call_id,
                       note, start_seq, registered_at, registered, outcome, rev";
        let written = match &mut self.0 {
            ConnectionKind::Postgres(conn) => sql(query(&format!(
                "INSERT INTO view_process_directory ({columns})
                 SELECT $1, $2, $3, 'cold-process', 'fixture-device',
                        'history-' || lpad(i::text, 4, '0'), 'Cold fixture'::bytea,
                        i + 10000, i, FALSE, 'completed', 1
                 FROM generate_series($4::int, $5::int) AS numbers(i)"
            )).bind(product).bind(session).bind(agent).bind(first).bind(last).execute(conn),
                "seed PostgreSQL cold process history").await.rows_affected(),
            ConnectionKind::Mysql(conn) => {
                let sequence = serde_json::to_string(&(first..=last).collect::<Vec<_>>()).unwrap();
                sql(query(&format!(
                    "INSERT INTO view_process_directory ({columns})
                     SELECT ?, ?, ?, 'cold-process', 'fixture-device',
                            concat('history-', lpad(i, 4, '0')), 'Cold fixture',
                            i + 10000, i, FALSE, 'completed', 1
                     FROM JSON_TABLE(?, '$[*]' COLUMNS (i INT PATH '$')) AS numbers"
                )).bind(product).bind(session).bind(agent).bind(sequence).execute(conn),
                    "seed MySQL cold process history").await.rows_affected()
            }
        };
        assert_eq!(written, u64::try_from(last - first + 1).unwrap());
        let ConnectionKind::Postgres(conn) = &mut self.0 else { return };
        sql(conn.execute("ANALYZE view_process_directory"),
            "refresh PostgreSQL cold process directory statistics").await;
    }

    pub(super) async fn seed_completed_catalogues(
        &mut self,
        product: &str,
        session: &str,
        agent: &str,
        first: i32,
        last: i32,
    ) -> i64 {
        self.seed_cold_process_history(product, session, agent, first, last).await;
        // Real starts allocate from the session sequence, after the fixture's
        // historical starts, whose positions are 10_000 + their fixture ID.
        let history_head = 10_000 + i64::from(last);
        let columns = "product_id, session_id, agent_id, parent_agent_id, parent_call_id,
                       definition_name, creation_state, status, last_outcome, folded_through,
                       rev, agent_rev, inbox_rev, subagent_change_rev";
        let fixed = "'review', 'created', 'idle', 'completed', 1, 1, 1, 0, 1";
        let written = match &mut self.0 {
            ConnectionKind::Postgres(conn) => {
                let inserted = sql(query(&format!(
                    "INSERT INTO view_agent ({columns})
                     SELECT $1, $2, 'seed-child-' || lpad(i::text, 4, '0'), $3,
                            'seed-call-' || lpad(i::text, 4, '0'), {fixed}
                     FROM generate_series($4::int, $5::int) AS numbers(i)"
                )).bind(product).bind(session).bind(agent).bind(first).bind(last).execute(&mut *conn),
                    "seed PostgreSQL completed children").await.rows_affected();
                let advanced = sql(query(
                    "UPDATE view_agent SET process_directory_rev = 1, journal_head = $4
                     WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
                       AND process_directory_rev = 0 AND journal_head < $4"
                ).bind(product).bind(session).bind(agent).bind(history_head).execute(&mut *conn),
                    "advance PostgreSQL cold history positions").await;
                assert_eq!(advanced.rows_affected(), 1);
                sql(conn.execute("ANALYZE view_agent"), "refresh PostgreSQL child statistics").await;
                inserted
            }
            ConnectionKind::Mysql(conn) => {
                let sequence = serde_json::to_string(&(first..=last).collect::<Vec<_>>()).unwrap();
                let inserted = sql(query(&format!(
                    "INSERT INTO view_agent ({columns})
                     SELECT ?, ?, concat('seed-child-', lpad(i, 4, '0')), ?,
                            concat('seed-call-', lpad(i, 4, '0')), {fixed}
                     FROM JSON_TABLE(?, '$[*]' COLUMNS (i INT PATH '$')) AS numbers"
                )).bind(product).bind(session).bind(agent).bind(sequence).execute(&mut *conn),
                    "seed MySQL completed children").await.rows_affected();
                let advanced = sql(query(
                    "UPDATE view_agent SET process_directory_rev = 1, journal_head = ?
                     WHERE product_id = ? AND session_id = ? AND agent_id = ?
                       AND process_directory_rev = 0 AND journal_head < ?"
                ).bind(history_head).bind(product).bind(session).bind(agent).bind(history_head)
                    .execute(&mut *conn), "advance MySQL cold history positions").await;
                assert_eq!(advanced.rows_affected(), 1);
                sql(conn.execute("ANALYZE TABLE view_agent"), "refresh MySQL child statistics").await;
                inserted
            }
        };
        assert_eq!(written, u64::try_from(last - first + 1).unwrap());
        history_head
    }

    pub(super) async fn seed_read_only_observation_scope(
        &mut self,
        owner: &str,
        other: &str,
        session: &str,
        child: &str,
    ) {
        // The public creation endpoint allocates its own session IDs. Copy
        // only the committed read model to exercise the identical identity
        // and cursor coordinates under two authorized fixture products.
        macro_rules! agent_rows {
            ($other:literal, $metadata:literal, $owner:literal, $session:literal, $child:literal) => {
                concat!(
                    "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id,
                        parent_call_id, definition_name, creation_state, status, metadata,
                        folded_through, rev, agent_rev, inbox_rev, timeline_reset_rev)
                     SELECT ", $other, ", session_id, agent_id, parent_agent_id, parent_call_id,
                            definition_name, creation_state, status,
                            CASE WHEN parent_agent_id IS NULL THEN ", $metadata, " ELSE metadata END,
                            folded_through, rev, agent_rev, inbox_rev, timeline_reset_rev
                     FROM view_agent WHERE product_id = ", $owner, " AND session_id = ", $session,
                    " AND (parent_agent_id IS NULL OR agent_id = ", $child, ")"
                )
            };
        }
        macro_rules! run_cards {
            ($other:literal, $owner:literal, $session:literal, $child:literal) => {
                concat!(
                    "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx,
                        entry_key, last_seq, rev, run_id, kind, payload, ended_at, completed)
                     SELECT ", $other, ", session_id, agent_id, seq, idx, entry_key, last_seq, rev,
                            run_id, kind, payload, ended_at, completed
                     FROM view_timeline WHERE product_id = ", $owner, " AND session_id = ", $session,
                    " AND agent_id = ", $child, " AND kind = 'run'"
                )
            };
        }
        let metadata = json!({"label":"Other product history"}).to_string();
        let (agents, cards) = match &mut self.0 {
            ConnectionKind::Postgres(conn) => {
                let mut tx = sql(conn.begin(), "begin other product observation fixture").await;
                let agents = sql(query(agent_rows!("$1", "$2", "$3", "$4", "$5"))
                    .bind(other).bind(&metadata).bind(owner).bind(session).bind(child)
                    .execute(&mut *tx), "seed other product agents").await.rows_affected();
                let cards = sql(query(run_cards!("$1", "$2", "$3", "$4"))
                    .bind(other).bind(owner).bind(session).bind(child)
                    .execute(&mut *tx), "seed other product run cards").await.rows_affected();
                sql(tx.commit(), "commit other product observation fixture").await;
                (agents, cards)
            }
            ConnectionKind::Mysql(conn) => {
                let mut tx = sql(conn.begin(), "begin other product observation fixture").await;
                let agents = sql(query(agent_rows!("?", "?", "?", "?", "?"))
                    .bind(other).bind(&metadata).bind(owner).bind(session).bind(child)
                    .execute(&mut *tx), "seed other product agents").await.rows_affected();
                let cards = sql(query(run_cards!("?", "?", "?", "?"))
                    .bind(other).bind(owner).bind(session).bind(child)
                    .execute(&mut *tx), "seed other product run cards").await.rows_affected();
                sql(tx.commit(), "commit other product observation fixture").await;
                (agents, cards)
            }
        };
        assert_eq!((agents, cards), (2, 2));
    }

    pub(super) async fn facts(&mut self, session: &str) -> Vec<Fact> {
        self.agent_facts(session, "m").await
    }

    /// A-07: an empty inbox with no child and no background process is `NoSource`,
    /// and WaitMailbox then skips instead of suspending. One durable process row
    /// makes the status waitable so the suspend batch is the one under test.
    pub(super) async fn mark_waitable_source(&mut self, product: &str, session: &str) {
        match &mut self.0 {
            ConnectionKind::Postgres(conn) => {
                sql(
                    query(
                        "INSERT INTO background_process
                            (product_id, session_id, agent_id, process_id, call_id, device_id, note, registered_at)
                         VALUES ($1, $2, 'm', 'p0-source', 'source', 'device', $3, 1)",
                    )
                    .bind(product)
                    .bind(session)
                    .bind(b"source".as_slice())
                    .execute(conn),
                    "mark a durable wait source",
                )
                .await;
            }
            ConnectionKind::Mysql(conn) => {
                sql(
                    query(
                        "INSERT INTO background_process
                            (product_id, session_id, agent_id, process_id, call_id, device_id, note, registered_at)
                         VALUES (?, ?, 'm', 'p0-source', 'source', 'device', ?, 1)",
                    )
                    .bind(product)
                    .bind(session)
                    .bind("source")
                    .execute(conn),
                    "mark a durable wait source",
                )
                .await;
            }
        }
    }

    pub(super) async fn agent_facts(&mut self, session: &str, agent: &str) -> Vec<Fact> {
        type Row = (i64, String, Option<String>, f64, String);
        let rows: Vec<Row> = match &mut self.0 {
            ConnectionKind::Postgres(conn) => sql(query_as(
                "SELECT seq, type, run_id, occurred_at, content FROM journal
                  WHERE session_id = $1 AND agent_id = $2 ORDER BY seq"
            ).bind(session).bind(agent).fetch_all(conn), "read PostgreSQL journal facts").await,
            ConnectionKind::Mysql(conn) => sql(query_as(
                "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci, occurred_at, content
                   FROM journal WHERE session_id = ? AND agent_id = ? ORDER BY seq"
            ).bind(session).bind(agent).fetch_all(conn), "read MySQL journal facts").await,
        };
        rows.into_iter()
            .map(|(seq, kind, run_id, occurred_at, content)| Fact {
                seq,
                kind,
                run_id,
                occurred_at,
                content: serde_json::from_str(&content).expect("stored journal fact JSON"),
            })
            .collect()
    }

    pub(super) async fn lease(&mut self, session: &str) -> (f64, Option<Lease>) {
        self.agent_lease(session, "m").await
    }

    pub(super) async fn agent_lease(&mut self, session: &str, agent: &str) -> (f64, Option<Lease>) {
        // LEFT JOIN preserves the database's own clock sample even after a terminal commit
        // has removed the lease. A fixture wall clock cannot decide the negative assertion.
        type Row = (f64, Option<String>, Option<String>, Option<f64>);
        let (now, holder, token, expires_at): Row = match &mut self.0 {
            ConnectionKind::Postgres(conn) => sql(query_as(
                "SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision, l.holder, l.token, l.expires_at
                   FROM (SELECT 1) AS clock LEFT JOIN lease l ON l.session_id = $1 AND l.agent_id = $2"
            ).bind(session).bind(agent).fetch_one(conn), "observe PostgreSQL lease and clock").await,
            ConnectionKind::Mysql(conn) => sql(query_as(
                "SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)) + 0E0,
                        l.holder COLLATE utf8mb4_0900_ai_ci, l.token COLLATE utf8mb4_0900_ai_ci, l.expires_at
                   FROM (SELECT 1) AS clock LEFT JOIN lease l ON l.session_id = ? AND l.agent_id = ?"
            ).bind(session).bind(agent).fetch_one(conn), "observe MySQL lease and clock").await,
        };
        let lease = match (holder, token, expires_at) {
            (Some(holder), Some(token), Some(expires_at)) => Some(Lease {
                holder,
                token,
                expires_at,
            }),
            (None, None, None) => None,
            _ => panic!("partial lease row"),
        };
        (now, lease)
    }
}
