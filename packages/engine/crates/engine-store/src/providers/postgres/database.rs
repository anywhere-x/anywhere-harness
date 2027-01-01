use crate::providers::migration::{self, Action};
use std::{
    future::Future,
    io,
    net::IpAddr,
    num::NonZeroU32,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection, Postgres};
use tokio::{
    net::TcpStream,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout_at},
};

use crate::{
    bench_sql::{Phase, Span, measure, span},
    providers::DEFAULT_STATEMENT_CACHE_SIZE,
    store::StoreError,
};

mod dsn;
mod resolver;
#[cfg(all(test, feature = "database-contract-tests"))]
mod tests;

// Keep the lock namespaces shared across providers connected to the same schema.
const DDL_LOCK_NAMESPACE: i32 = 7712001;
const SESSION_LOCK_NAMESPACE: i32 = 7712002;
/// Writers of one next-generation creation request serialize on the request
/// itself, since the session ID is not known until the transaction has located
/// (or allocated) it. Its own namespace keeps a request-number key from ever
/// colliding with a session-ID key. The locator's UNIQUE index is the final
/// arbiter; this lock only keeps concurrent writers from racing to it.
const CREATION_LOCK_NAMESPACE: i32 = 7712003;
const BUSINESS_BUDGET: Duration = Duration::from_secs(10);
const PROBE_BUDGET: Duration = Duration::from_secs(2);

#[cfg(feature = "database-contract-tests")]
macro_rules! comparison_offset {
    () => { " + COALESCE(NULLIF(pg_catalog.current_setting('anywhere_test.clock_offset_s', true), ''), '0')::double precision" };
}
#[cfg(not(feature = "database-contract-tests"))]
macro_rules! comparison_offset {
    () => { "" };
}
pub(super) use comparison_offset;

macro_rules! comparison_time {
    ($sample:expr) => {
        concat!("(", $sample, $crate::providers::postgres::database::comparison_offset!(), ")")
    };
}
pub(super) use comparison_time;

macro_rules! comparison_now {
    ($clock:literal) => {
        concat!("(EXTRACT(EPOCH FROM pg_catalog.", $clock, "())::double precision",
            $crate::providers::postgres::database::comparison_offset!(), ")")
    };
    () => { $crate::providers::postgres::database::comparison_now!("clock_timestamp") };
}
pub(super) use comparison_now;

/// PostgreSQL Store. Clones share the same connection limit and probe slot.
/// Independently connected providers coordinate in PostgreSQL.
#[derive(Clone)]
pub struct PostgresProvider {
    pool: Arc<Connections>,
    pub(super) deliveries: Arc<crate::store::start_queue::GroupQueue<super::delivery::RoutedDelivery>>,
    pub(super) results: Arc<crate::store::start_queue::GroupQueue<crate::store::start_queue::ResultIntake>>,
    pub(super) starts: Arc<crate::store::start_queue::FirstStartQueue>,
    pub(super) admissions: Arc<crate::store::start_queue::GroupQueue<Arc<crate::store::admission::PendingMessage>>>,
    pub(super) closes: Arc<crate::store::commit::queue::CloseQueue>,
    pub(super) parent_reads: Arc<super::observe::ParentReads>,
    pub(super) directory_reads: Arc<super::observe::DirectoryReads>,
    pub(super) publication_reads: Arc<super::observe::PublicationReads>,
    pub(super) watermark_reads: Arc<super::observe::WatermarkReads>,
    pub(super) step_reads: Arc<super::run::StepReads>,
    pub(super) lease_reads: Arc<crate::store::read_batch::ReadQueue<crate::store::lease::LeaseCheck, crate::store::LeaseStatus>>,
    pub(super) provenance_reads: Arc<super::config_provenance::ProvenanceReads>,
    /// CF-30: the mask builder and its bounded memo, shared by every clone.
    pub(super) masks: crate::store::step_mask::MaskState,
}

impl PostgresProvider {
    /// Create an isolated test pool whose comparisons use a shifted database clock.
    #[cfg(feature = "database-contract-tests")]
    pub async fn connect_with_test_clock_offset(
        options: PgConnectOptions,
        max_connections: NonZeroU32,
        budget: Duration,
        seconds: f64,
    ) -> Result<Self, StoreError> {
        if !seconds.is_finite() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid test clock offset").into());
        }
        Self::connect(options.options([("anywhere_test.clock_offset_s", seconds)]), max_connections, budget).await
    }

    /// Connect to an existing database. Set an explicit engine schema in the
    /// options' `search_path`. The provider pins the effective first schema on
    /// every connection. `budget` bounds one operation including pool wait.
    pub async fn connect(
        options: PgConnectOptions,
        max_connections: NonZeroU32,
        budget: Duration,
    ) -> Result<Self, StoreError> {
        Self::connect_with_schema(vec![options], None, max_connections, budget, DEFAULT_STATEMENT_CACHE_SIZE).await
    }

    /// Connect using the database operation budget declared by the deployment DSN.
    pub async fn connect_deployment(
        dsn: &str,
        schema: &str,
        max_connections: NonZeroU32,
        statement_cache_size: usize,
    ) -> Result<Self, StoreError> {
        Self::connect_dsn_with_cache(dsn, schema, max_connections, BUSINESS_BUDGET, statement_cache_size).await
    }

    /// Connect to the explicitly configured storage domain (CF-13). An empty
    /// schema selects `public`. Accepts PostgreSQL URL and libpq keyword forms.
    pub async fn connect_dsn(
        dsn: &str,
        schema: &str,
        max_connections: NonZeroU32,
        budget: Duration,
    ) -> Result<Self, StoreError> {
        Self::connect_dsn_with_cache(dsn, schema, max_connections, budget, DEFAULT_STATEMENT_CACHE_SIZE).await
    }

    async fn connect_dsn_with_cache(
        dsn: &str,
        schema: &str,
        max_connections: NonZeroU32,
        budget: Duration,
        statement_cache_size: usize,
    ) -> Result<Self, StoreError> {
        let schema = if schema.is_empty() { "public" } else { schema };
        let mut name = schema.bytes();
        if schema.len() > 63
            || !name
                .next()
                .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
            || !name.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(StoreError::UnsupportedDatabase);
        }
        let (options, connect_timeout) = dsn::parse_endpoints(dsn)?;
        let budget = connect_timeout.map_or(budget, |timeout| budget.min(timeout));
        Self::connect_with_schema(options, Some(schema), max_connections, budget, statement_cache_size).await
    }

    async fn connect_with_schema(
        mut endpoints: Vec<PgConnectOptions>,
        schema: Option<&str>,
        max_connections: NonZeroU32,
        budget: Duration,
        statement_cache_size: usize,
    ) -> Result<Self, StoreError> {
        let capacity = max_connections.get() as usize;
        if budget.is_zero() || capacity > Semaphore::MAX_PERMITS {
            return Err(StoreError::backend(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid PostgreSQL operation budget or pool capacity",
            )));
        }
        let budget = budget.min(BUSINESS_BUDGET);
        let deadline = operation_deadline(budget)?;
        let business = |endpoint: PgConnectOptions| {
            with_limits(endpoint, budget).statement_cache_capacity(statement_cache_size)
        };
        let options = business(endpoints.remove(0));
        let alternatives: Vec<_> = endpoints.into_iter().map(business).collect();
        let (connection, schema, database) = within(
            deadline, open_endpoints(&options, &alternatives, schema, deadline, None),
        ).await??;
        let namespace = deployment_namespace(&options, &alternatives, &database, &schema);
        let admissions = crate::store::start_queue::GroupQueue::new(max_connections.get());
        let publication_reads = super::observe::PublicationReads::for_observers(max_connections.get());
        Ok(Self {
            pool: Arc::new(Connections {
                options,
                alternatives,
                schema,
                database,
                namespace,
                budget,
                probe_slot: Arc::new(Semaphore::new(1)),
                max_connections,
                capacity: Arc::new(Semaphore::new(capacity)),
                ordinary_waiters: Semaphore::new(crate::store::read_batch::observer_slots(max_connections.get())),
                idle: Mutex::new(vec![connection]),
                closing: watch::channel(false).0,
            }),
            deliveries: Arc::new(admissions.sibling()),
            results: Arc::new(admissions.sibling()),
            starts: Arc::new(crate::store::start_queue::FirstStartQueue::mixed(admissions.sibling())),
            admissions: Arc::new(admissions),
            closes: Arc::new(crate::store::commit::queue::CloseQueue::new(max_connections.get())),
            parent_reads: Arc::new(super::observe::ParentReads::new()),
            directory_reads: Arc::new(publication_reads.sibling()),
            publication_reads: Arc::new(publication_reads),
            watermark_reads: Arc::new(super::observe::WatermarkReads::for_observers(max_connections.get())),
            step_reads: Arc::new(super::run::StepReads::new()),
            lease_reads: Arc::new(crate::store::read_batch::ReadQueue::new()),
            provenance_reads: Arc::new(super::config_provenance::ProvenanceReads::new()),
            masks: crate::store::step_mask::MaskState::new(),
        })
    }

    /// CF-30. Wire the deployment's model-output mask builder. Every clone of
    /// this provider shares it, and every public card it projects from now on is
    /// masked with the configuration in force for the step that produced it.
    /// Without a builder no card is masked: the deployment declares nothing.
    pub fn with_output_mask_factory(
        &self,
        factory: crate::store::step_mask::OutputMaskFactory,
    ) -> Self {
        self.masks.install(factory);
        self.clone()
    }

    /// Interrupt this pool's operations, then wait for the connection owners
    /// (including any resolver subprocess) to release their permits.
    pub async fn close(&self) -> Result<(), StoreError> {
        let pool = &self.pool;
        pool.closing.send_replace(true);
        pool.idle.lock().expect("idle connection pool poisoned").clear();
        let deadline = operation_deadline(BUSINESS_BUDGET)?;
        let _business = within(deadline, pool.capacity.acquire_many(pool.max_connections.get()))
            .await?.map_err(StoreError::backend)?;
        let _probe = within(deadline, pool.probe_slot.acquire())
            .await?.map_err(StoreError::backend)?;
        Ok(())
    }

    /// Open at least the requested number of pool connections before serving.
    /// One deadline covers acquiring the pool and opening all missing sockets.
    pub async fn warm_pool(&self, min_connections: u32) -> Result<(), StoreError> {
        if min_connections == 0 {
            return Ok(());
        }
        let pool = &self.pool;
        let max_connections = pool.max_connections.get();
        if min_connections > max_connections {
            return Err(StoreError::backend(io::Error::new(
                io::ErrorKind::InvalidInput,
                "PostgreSQL pool minimum exceeds capacity",
            )));
        }
        let deadline = operation_deadline(pool.budget)?;
        // With all checkout permits held, the idle count includes every live
        // business connection. Keep additions private until the minimum is met.
        let permits = Arc::new(pool.within(deadline, pool.capacity.clone().acquire_many_owned(max_connections))
            .await
            .map_err(retry_deadline)?
            .map_err(StoreError::backend)?);
        let idle = pool
            .idle
            .lock()
            .expect("idle connection pool poisoned")
            .len();
        let mut opened = Vec::new();
        for _ in idle..min_connections as usize {
            let connection = pool.within(deadline, pool.open_pinned_connection(
                &pool.options, &pool.alternatives, deadline, permits.clone(),
            ))
                .await
                .map_err(retry_deadline)??;
            opened.push(connection);
        }
        if Instant::now() >= deadline {
            return Err(StoreError::Retryable(Box::new(expired_deadline())));
        }
        let mut idle = pool.idle.lock().expect("idle connection pool poisoned");
        if *pool.closing.borrow() {
            return Err(StoreError::ConnectionLost);
        }
        idle.extend(opened);
        Ok(())
    }

    /// Stable input for a message bus namespace fingerprint. Cluster replicas
    /// agree on one canonical connection endpoint and schema.
    pub fn message_bus_namespace(&self) -> String {
        self.pool.namespace.clone()
    }

    /// SK-13. A single read-only connection probes the actual database without
    /// taking a business pool slot. The future owns and drops its socket on timeout.
    pub async fn probe(&self) -> bool {
        let Ok(slot) = self.pool.probe_slot.clone().try_acquire_owned() else {
            return false;
        };
        let slot = Arc::new(slot);
        let deadline = Instant::now() + PROBE_BUDGET;
        matches!(
            self.pool.within(deadline, async {
                let options: Vec<_> = std::iter::once(&self.pool.options).chain(&self.pool.alternatives)
                    .map(|endpoint| {
                        with_limits(endpoint.clone(), PROBE_BUDGET)
                            .application_name("anywhere-engine-probe")
                            .options([("default_transaction_read_only", "on")])
                    })
                    .collect();
                let (primary, alternatives) = options.split_first().ok_or(StoreError::UnsupportedDatabase)?;
                let mut connection = self.pool.open_pinned_connection(primary, alternatives, deadline, slot.clone()).await?;
                let value: i32 = query_scalar("SELECT 1")
                    .fetch_one(&mut connection)
                    .await
                    .map_err(StoreError::backend)?;
                connection.close().await.map_err(StoreError::backend)?;
                Ok::<_, StoreError>(value == 1 && Instant::now() < deadline)
            })
            .await,
            Ok(Ok(true))
        )
    }

    /// Only a completely empty namespace can be initialized by service startup.
    pub async fn initialize_schema(&self) -> Result<(), StoreError> {
        self.schema_action(Action::Start).await.map(|_| ())
    }

    pub async fn offline_database(&self, upgrade: bool) -> Result<Option<i32>, StoreError> {
        self.schema_action(if upgrade { Action::Upgrade } else { Action::Status }).await
    }

    async fn schema_action(&self, action: Action) -> Result<Option<i32>, StoreError> {
        self.write_ddl(move |connection| {
            Box::pin(async move {
                // The engine digests the exact UTF-8 bytes of request numbers and
                // relies on generated columns (for example `inbox.request_digest`)
                // reproducing those same bytes inside the server. On a database whose
                // server encoding is not UTF8, `text::bytea` yields that encoding's
                // bytes instead, so the stored digest would not match what the engine
                // computes. This is a property of the database, not of the connection:
                // it cannot be overridden per session, so a non-UTF8 database is
                // refused before any DDL runs.
                let utf8: bool = query_scalar(
                    "SELECT pg_catalog.pg_encoding_to_char(pg_catalog.pg_database.encoding) = 'UTF8'
                     FROM pg_catalog.pg_database
                     WHERE datname = pg_catalog.current_database()",
                )
                .fetch_one(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
                if !utf8 {
                    return Err(StoreError::backend(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "schema initialization requires a PostgreSQL database with server_encoding UTF8",
                    )));
                }
                // An existing table can bypass the compression checks in CREATE IF NOT EXISTS.
                let supports_lz4: bool = query_scalar(
                    "SELECT pg_catalog.current_setting('server_version_num')::integer >= 140000
                         AND EXISTS (
                             SELECT 1 FROM pg_catalog.pg_settings
                             WHERE name = 'default_toast_compression'
                               AND 'lz4' = ANY(enumvals)
                         )",
                )
                .fetch_one(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
                if !supports_lz4 {
                    return Err(StoreError::backend(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "schema initialization requires PostgreSQL 14 or later built with LZ4",
                    )));
                }
                // Extension-owned objects (e.g. pg_stat_statements views) are infrastructure,
                // not an existing application database. Never ignore user-owned objects.
                let (objects, markers): (i64, i64) = query_as(
                    "SELECT COUNT(*), COUNT(*) FILTER (WHERE c.relname = 'engine_schema' AND c.relkind = 'r')
                         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                         WHERE n.nspname = pg_catalog.current_schema() AND c.relkind IN ('r','p','v','m','S','f')
                           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                               WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = c.oid
                                 AND d.refclassid = 'pg_catalog.pg_extension'::regclass AND d.deptype = 'e')",
                ).fetch_one(&mut *connection).await.map_err(StoreError::backend)?;
                if objects == 0 {
                    if action != Action::Start { return Ok(None); }
                    (&mut *connection).execute(include_str!("schema.sql")).await.map_err(StoreError::backend)?;
                } else if markers != 1 {
                    return Err(StoreError::UnsupportedDatabase);
                }
                let version: i32 = query_scalar("SELECT version FROM engine_schema WHERE singleton = 1")
                    .fetch_one(&mut *connection).await.map_err(StoreError::backend)?;
                if action == Action::Status { return Ok(Some(version)); }
                if action == Action::Upgrade {
                    for step in migration::pending(version, migration::STEPS)? {
                        if step.from == 4 {
                            backfill_metrics(&mut *connection, step.postgres).await?;
                        } else {
                            (&mut *connection).execute(step.postgres).await.map_err(StoreError::backend)?;
                        }
                        if step.from == 6 {
                            migration::backfill_archives!(&mut *connection, migration::ARCHIVE_AGENTS, "$1", "$2", "$3", "$4");
                            (&mut *connection).execute(migration::DROP_ARCHIVE_INDEX).await.map_err(StoreError::backend)?;
                        }
                        let changed = query("UPDATE engine_schema SET version = $1 WHERE singleton = 1 AND version = $2")
                            .bind(step.from + 1).bind(step.from).execute(&mut *connection).await.map_err(StoreError::backend)?;
                        if changed.rows_affected() != 1 { return Err(StoreError::UnsupportedDatabase); }
                    }
                } else if version != migration::VERSION {
                    return Err(StoreError::UnsupportedDatabase);
                }
                let has_current_identity: bool = query_scalar(
                    "SELECT pg_catalog.to_regclass('view_agent') IS NULL OR (
                     (SELECT COUNT(*) FROM pg_catalog.pg_attribute WHERE attrelid=pg_catalog.to_regclass('device_endpoint_bindings')
                       AND attname IN ('binding_kind','reconnect_digest') AND NOT attisdropped) = 2
                     AND pg_catalog.to_regclass('view_input_result') IS NOT NULL
                     AND EXISTS (SELECT 1 FROM pg_catalog.pg_index
                         WHERE indrelid = pg_catalog.to_regclass('product_rotation_receipts')
                           AND indisprimary AND indisvalid AND indnkeyatts = 2
                           AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'request_id')
                     AND pg_catalog.to_regclass('view_compaction_input') IS NOT NULL
                     AND pg_catalog.to_regclass('view_review_input') IS NOT NULL
                     AND pg_catalog.to_regclass('view_subagent_detail_arguments') IS NOT NULL
                     AND pg_catalog.to_regclass('tool_result_identity') IS NOT NULL
                     AND pg_catalog.to_regclass('run_input_source_position') IS NOT NULL
                     AND pg_catalog.to_regclass('hook_boundary_position') IS NOT NULL
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                          WHERE attrelid IN (pg_catalog.to_regclass('view_agent'), pg_catalog.to_regclass('archive_block'))
                            AND attname = 'creation_content_digest' AND NOT attisdropped
                            AND atttypid = 'pg_catalog.bytea'::regtype)
                     AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                          WHERE attrelid = pg_catalog.to_regclass('archive_block')
                            AND attname = 'is_main' AND NOT attisdropped
                            AND atttypid = 'pg_catalog.bool'::regtype AND attnotnull)
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('compaction_receipt')
                           AND attname = 'result_digest' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.bytea'::regtype AND attnotnull
                     )
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('run_source_identity')
                           AND attname = 'batch_digest' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.bytea'::regtype
                     )
                     AND (SELECT count(*) = 6 FROM pg_catalog.pg_attribute
                          WHERE attrelid = pg_catalog.to_regclass('run_source_identity')
                            AND attname IN ('block_call_id', 'block_kind', 'consumed_at', 'delivery_digest',
                                   'creation_digest', 'creation_format_version') AND NOT attisdropped)
                     AND (
                         SELECT count(*) = 2 FROM pg_catalog.pg_trigger
                         WHERE tgrelid = pg_catalog.to_regclass('journal') AND NOT tgisinternal
                           AND tgenabled IN ('O', 'A')
                           AND tgname IN ('journal_record_run_source_identity', 'journal_remove_run_source_identity')
                     )
                     AND pg_catalog.to_regclass('view_process_directory') IS NOT NULL
                     -- BL-30: the agent name column, nullable for every row written before it.
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname IN ('model_metrics', 'compaction_archives') AND NOT attisdropped
                           AND atttypid = 'pg_catalog.text'::regtype AND NOT attnotnull)
                     AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'agent_name' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.text'::regtype AND NOT attnotnull)
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('background_process')
                           AND attname IN ('command', 'cwd') AND NOT attisdropped
                           AND atttypid = 'pg_catalog.text'::regtype AND NOT attnotnull
                     )
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_process_directory')
                           AND attname IN ('command', 'cwd') AND NOT attisdropped
                           AND atttypid = 'pg_catalog.text'::regtype AND NOT attnotnull
                     )
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname IN ('process_directory_rev', 'process_directory_generation')
                           AND NOT attisdropped
                           AND atttypid = 'pg_catalog.int8'::regtype AND attnotnull
                     )
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index
                         WHERE indexrelid = pg_catalog.to_regclass('view_process_directory_changes')
                           AND indrelid = pg_catalog.to_regclass('view_process_directory')
                           AND indisvalid AND indisready AND indnkeyatts = 4 AND indpred IS NULL
                           AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'rev'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 4, true) = 'start_seq'
                     )
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'subagent_change_rev' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.int8'::regtype AND attnotnull
                     )
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index
                         WHERE indexrelid = pg_catalog.to_regclass('view_agent_subagent_changes')
                           AND indrelid = pg_catalog.to_regclass('view_agent')
                           AND indisvalid AND indisready AND indnkeyatts = 5
                           AND pg_catalog.pg_get_expr(indpred, indrelid) = '(parent_agent_id IS NOT NULL)'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'parent_agent_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 4, true) = 'subagent_change_rev'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 5, true) = 'agent_id'
                           AND indcollation[4] = 'pg_catalog.\"C\"'::pg_catalog.regcollation
                     )
                     -- The lease claim's owner read looks the agent up by (session_id, agent_id)
                     -- with no product to narrow on. Name the exact key so an index rebuilt on
                     -- another column order is refused instead of degrading every claim into a
                     -- sequential scan of view_agent.
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index
                         WHERE indexrelid = pg_catalog.to_regclass('view_agent_local_identity')
                           AND indrelid = pg_catalog.to_regclass('view_agent')
                           AND indisvalid AND indisready AND indnkeyatts = 3 AND indpred IS NULL
                           AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'session_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'agent_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'product_id'
                     )
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_index
                         WHERE indexrelid IN (pg_catalog.to_regclass('view_agent_child_active'),
                                              pg_catalog.to_regclass('view_agent_child_pending'))
                           AND indrelid = pg_catalog.to_regclass('view_agent')
                           AND indisvalid AND indisready AND indpred IS NOT NULL)
                     AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_run_step')
                           AND attname IN ('approval_config', 'approval_config_digest') AND NOT attisdropped
                           AND atttypid = 'pg_catalog.text'::regtype) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'journal_head' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.int8'::regtype AND attnotnull
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'inherited_subagents' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.text'::regtype
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'config_sources' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.jsonb'::regtype AND attnotnull
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'subagent_result' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.bytea'::regtype
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'answer_seq' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.int8'::regtype AND NOT attnotnull
                     ) AND NOT EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'subagent_result_public' AND NOT attisdropped
                     ) AND NOT EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_context')
                           AND attname = 'public_output' AND NOT attisdropped
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'dispatch_run' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.jsonb'::regtype
                     ) AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname IN ('first_round_started_at', 'first_round_finished_at')
                           AND NOT attisdropped AND atttypid = 'pg_catalog.float8'::regtype
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname = 'last_input_at' AND NOT attisdropped
                           AND atttypid = 'pg_catalog.float8'::regtype AND NOT attnotnull
                     ) AND (
                         SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                         WHERE attrelid = pg_catalog.to_regclass('view_agent')
                           AND attname IN ('environment_notice_step', 'rewind_seq') AND NOT attisdropped
                           AND atttypid = 'pg_catalog.int8'::regtype AND NOT attnotnull
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index
                         WHERE indrelid = pg_catalog.to_regclass('view_agent')
                           AND indisprimary AND indisvalid AND indnkeyatts = 3
                           AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'agent_id'
                     ) AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index
                         WHERE indrelid = pg_catalog.to_regclass('run_identity')
                           AND indisprimary AND indisvalid AND indisready AND indnkeyatts = 3
                           AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                           AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'run_id'
                     ))",
                )
                .fetch_one(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
                if !has_current_identity {
                    return Err(StoreError::UnsupportedDatabase);
                }
                let present: i64 = query_scalar(&format!(
                    "SELECT (SELECT count(*) FROM pg_catalog.pg_class c
                              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                             WHERE n.nspname = pg_catalog.current_schema()
                               AND c.relkind IN ('r', 'i') AND c.relname = ANY({}))
                          + (SELECT count(*) FROM pg_catalog.pg_proc p
                              JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                             WHERE n.nspname = pg_catalog.current_schema() AND p.proname = ANY({}))
                          + (SELECT count(*) FROM pg_catalog.pg_trigger t
                              JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
                              JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                             WHERE n.nspname = pg_catalog.current_schema()
                               AND NOT t.tgisinternal AND t.tgname = ANY({}))",
                    relations(), functions(), triggers(),
                ))
                .fetch_one(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
                if usize::try_from(present).ok() != Some(SCHEMA_OBJECTS) {
                    return Err(StoreError::UnsupportedDatabase);
                }
                // `CREATE TABLE IF NOT EXISTS` leaves an existing `inbox`
                // untouched, so a database written under the previous layout
                // would start with the new column missing and fail
                // only at the first next-generation write. The structure is
                // the identity: name what the code relies on and refuse to
                // start on anything else, instead of guessing.
                let (column, hot_locator, archived_locator, session_sequence, tool_state_key,
                    inbox_request_digest):
                    (bool, bool, bool, bool, bool, bool) = query_as(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                     WHERE pg_attribute.attrelid = 'inbox'::regclass
                                       AND pg_attribute.attname = 'input_format' AND NOT pg_attribute.attisdropped)
                           AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                     WHERE attrelid = 'view_agent'::regclass AND attname = 'context_archive_seq'
                                       AND NOT attisdropped AND attnotnull AND atttypid = 'pg_catalog.int8'::regtype)
                           AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                     WHERE attrelid = 'view_agent'::regclass AND attname = 'answer_seq'
                                       AND NOT attisdropped AND NOT attnotnull AND atttypid = 'pg_catalog.int8'::regtype)
                           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                     WHERE attrelid = 'view_agent'::regclass AND attname = 'subagent_result_public'
                                       AND NOT attisdropped)
                           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                     WHERE attrelid = 'view_context'::regclass AND attname = 'public_output'
                                       AND NOT attisdropped)
                           AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                                     WHERE attrelid = 'background_process'::regclass
                                       AND attname IN ('command', 'cwd') AND NOT attisdropped
                                       AND atttypid = 'pg_catalog.text'::regtype AND NOT attnotnull)
                           AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
                                     WHERE attrelid = 'view_process_directory'::regclass
                                       AND attname IN ('command', 'cwd') AND NOT attisdropped
                                       AND atttypid = 'pg_catalog.text'::regtype AND NOT attnotnull),
                           EXISTS (SELECT 1 FROM pg_catalog.pg_indexes
                                     WHERE schemaname = pg_catalog.current_schema()
                                       AND tablename = 'view_agent' AND indexname = 'view_agent_creation_request'),
                           EXISTS (SELECT 1 FROM pg_catalog.pg_indexes
                                     WHERE schemaname = pg_catalog.current_schema()
                                       AND tablename = 'archive_block' AND indexname = 'archive_block_creation_request'),
                           EXISTS (SELECT 1 FROM pg_catalog.pg_index
                                     WHERE indexrelid = pg_catalog.to_regclass('journal_session_sequence')
                                       AND indrelid = pg_catalog.to_regclass('journal')
                                       AND indisunique AND indisvalid AND indisready
                                       AND indnkeyatts = 3 AND indpred IS NULL
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'seq'),
                           EXISTS (SELECT 1 FROM pg_catalog.pg_index
                                     WHERE indrelid = 'view_tool_state'::regclass
                                       AND indisprimary AND indisvalid AND indnkeyatts = 4
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'agent_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 4, true) = 'key'),
                           -- Pending-input deduplication narrows on this index and the row's
                           -- own request bytes confirm the match. Name the exact key so an index
                           -- rebuilt on another column (say `request_id`, or the digest of a
                           -- different expression) is refused instead of silently degrading the
                           -- lookup into a scan of the agent's inbox.
                           EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                     WHERE pg_attribute.attrelid = 'inbox'::regclass
                                       AND pg_attribute.attname = 'request_digest'
                                       AND NOT pg_attribute.attisdropped AND pg_attribute.attgenerated = 's'
                                       AND pg_attribute.atttypid = 'pg_catalog.bytea'::regtype)
                           AND EXISTS (SELECT 1 FROM pg_catalog.pg_index
                                     WHERE indexrelid = pg_catalog.to_regclass('inbox_input_result_request')
                                       AND indrelid = pg_catalog.to_regclass('inbox')
                                       AND indisvalid AND indisready AND indnkeyatts = 4 AND indpred IS NULL
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'product_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 2, true) = 'session_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 3, true) = 'agent_id'
                                       AND pg_catalog.pg_get_indexdef(indexrelid, 4, true) = 'request_digest')",
                )
                .fetch_one(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
                if !(column && hot_locator && archived_locator && session_sequence && tool_state_key
                    && inbox_request_digest)
                {
                    return Err(StoreError::UnsupportedDatabase);
                }
                // The locator indexes must key on exactly the expression the
                // lookups compute: an index keyed on a different digest of the
                // request number (a bare `text::bytea` cast, say, which reads
                // `\x41` and `A` as the same bytes) would silently merge
                // distinct requests. The comparison is made by the same server
                // that will run the lookups: a benchmark index with the
                // intended expression is built on an empty probe table, its
                // key and predicate are deparsed with `pg_get_expr` exactly as
                // the live index's are, and the whole probe is rolled back.
                // Deparsing both on one connection makes the check independent
                // of how a given server version or session setting renders
                // string literals. The probe table carries the same column
                // names and types as the tables the live indexes sit on, so a
                // column reference deparses identically; it is created here
                // under the schema fence the initializer already holds, on the
                // same CREATE privilege the engine's own tables use, and it is
                // never built on a business table, so no business row is
                // locked or scanned. A pre-existing relation of that name is
                // not reused: the probe fails to build and the start is refused.
                query("SAVEPOINT creation_locator_check")
                    .execute(&mut *connection)
                    .await
                    .map_err(StoreError::backend)?;
                let probed = query(
                    "CREATE TABLE zz_creation_locator_probe (
                         product_id text, parent_agent_id text, creation_request_id text, payload bytea)",
                )
                .execute(&mut *connection)
                .await;
                let mut same_expressions = probed.is_ok();
                if same_expressions {
                    for (live, benchmark, predicate) in [
                        ("view_agent_creation_request", "zz_creation_locator_probe_hot",
                         "WHERE parent_agent_id IS NULL AND creation_request_id IS NOT NULL"),
                        ("archive_block_creation_request", "zz_creation_locator_probe_archived",
                         "WHERE creation_request_id IS NOT NULL AND payload IS NOT NULL"),
                    ] {
                        let built = query(&format!(
                            "CREATE UNIQUE INDEX {benchmark} ON zz_creation_locator_probe (product_id, \
                             sha256(replace(creation_request_id, E'\\\\', E'\\\\\\\\')::bytea)) {predicate}"
                        ))
                        .execute(&mut *connection)
                        .await;
                        let (key, predicate) = match built {
                            Ok(_) => {
                                let (key, predicate): (bool, bool) = query_as(
                                    "SELECT (SELECT pg_catalog.pg_get_expr(pg_index.indexprs, pg_index.indrelid)
                                               FROM pg_catalog.pg_index
                                              WHERE pg_index.indexrelid = pg_catalog.to_regclass($1))
                                             = (SELECT pg_catalog.pg_get_expr(pg_index.indexprs, pg_index.indrelid)
                                                  FROM pg_catalog.pg_index
                                                 WHERE pg_index.indexrelid = pg_catalog.to_regclass($2)),
                                           (SELECT pg_catalog.pg_get_expr(pg_index.indpred, pg_index.indrelid)
                                               FROM pg_catalog.pg_index
                                              WHERE pg_index.indexrelid = pg_catalog.to_regclass($1))
                                             = (SELECT pg_catalog.pg_get_expr(pg_index.indpred, pg_index.indrelid)
                                                  FROM pg_catalog.pg_index
                                                 WHERE pg_index.indexrelid = pg_catalog.to_regclass($2))",
                                )
                                .bind(live)
                                .bind(benchmark)
                                .fetch_one(&mut *connection)
                                .await
                                .map_err(StoreError::backend)?;
                                (key, predicate)
                            }
                            // A benchmark that cannot even be built (an unsupported
                            // cast, a missing function) is itself a refusal.
                            Err(_) => (false, false),
                        };
                        if !(key && predicate) {
                            same_expressions = false;
                        }
                    }
                }
                query("ROLLBACK TO SAVEPOINT creation_locator_check")
                    .execute(&mut *connection)
                    .await
                    .map_err(StoreError::backend)?;
                query("RELEASE SAVEPOINT creation_locator_check")
                    .execute(&mut *connection)
                    .await
                    .map_err(StoreError::backend)?;
                if !same_expressions {
                    return Err(StoreError::UnsupportedDatabase);
                }
                Ok(Some(migration::VERSION))
            })
        })
        .await
    }

    pub(super) async fn bounded_read<T>(
        &self,
        operation: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        self.pool.within(deadline, operation).await?
    }

    pub(super) async fn read<T>(
        &self,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        self.read_in(Queue::Ordinary, operation).await
    }

    pub(super) async fn read_watermarks<T>(
        &self,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        self.read_in(Queue::Watermarks, operation).await
    }

    async fn read_in<T>(
        &self,
        queue: Queue,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        let mut checkout = self.pool.within(deadline, self.pool.checkout_in(deadline, queue)).await??;
        let value = self.pool.within(
            deadline,
            measure(Phase::Work, operation(&mut checkout.connection)),
        )
        .await??;
        self.pool.put_back(checkout);
        Ok(value)
    }

    pub(super) async fn read_snapshot<T: Send + 'static>(
        &self,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        let mut checkout = self.pool.within(deadline, self.pool.checkout(deadline)).await??;
        let value = self.pool.within(deadline, async {
            let mut transaction = measure(
                Phase::Begin,
                checkout
                    .connection
                    .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"),
            )
            .await
            .map_err(StoreError::backend)?;
            let result = measure(Phase::Work, operation(&mut transaction)).await?;
            measure(Phase::Commit, transaction.commit())
                .await
                .map_err(StoreError::backend)?;
            Ok::<_, StoreError>(result)
        })
        .await??;
        self.pool.put_back(checkout);
        Ok(value)
    }

    // The queue never holds a socket while gathering. Each member owns a
    // different session; the existing lock path orders their advisory keys.
    // Rollback or connection discard precedes dropping the last reply sender.
    pub(super) async fn write_group<R>(
        &self,
        mut ticket: crate::store::start_queue::Ticket<R>,
        deadline: Instant,
        operation: impl for<'a> FnOnce(&'a mut PgConnection, &'a [crate::store::start_queue::Member<R>])
            -> Operation<'a, Vec<R::Outcome>> + Send + 'static,
    ) -> Result<Option<R::Outcome>, StoreError>
    where
        R: crate::store::start_queue::GroupRequest + 'static,
        R::Outcome: 'static,
    {
        let phase = ticket.phase();
        let result = self.within_write(deadline, async {
            let now = Instant::now();
            let until = now + deadline.saturating_duration_since(now) / 4;
            if let Some(members) = ticket.collect().await {
                let members = Arc::new(members);
                let sessions: Vec<_> = members.iter().map(|m| m.request.member_key()).collect();
                let writer = members.clone();
                let gate = phase.clone();
                if let Ok(conn) = self.checkout_write(until).await {
                    let result = self.write_on_checkout(&sessions, conn, until, move |conn| Box::pin(async move {
                        let outcomes = operation(conn, &writer).await?;
                        if outcomes.len() != writer.len() {
                            return Err(StoreError::InconsistentState);
                        }
                        if !gate.issue_if(|| Instant::now() < until && !writer.iter().any(|m| m.cancelled())) {
                            return Err(StoreError::WriteCancelled);
                        }
                        Ok(outcomes)
                    })).await;
                    match result {
                        Ok(outcomes) => {
                            let members = Arc::try_unwrap(members).map_err(|_| StoreError::InconsistentState)?;
                            for (member, outcome) in members.into_iter().zip(outcomes) {
                                member.publish(outcome);
                            }
                        }
                        Err(error) if phase.issued() => return Err(error),
                        Err(_) => {} // isolated fallback before COMMIT only
                    }
                }
            }
            ticket.receive(Ok(())).await
        }).await;
        phase.classify(result)
    }

    pub(super) async fn write<T>(
        &self,
        session_id: Option<&str>,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        self.write_sessions(session_id.as_slice(), operation).await
    }

    /// A fork locks both its source and its stable destination before reading either.
    pub(super) async fn write_sessions<T>(
        &self,
        sessions: &[&str],
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        let checkout = self.checkout_write(deadline).await?;
        self.write_on_checkout(sessions, checkout, deadline, operation)
            .await
    }

    /// Try a side-effect-free autocommit read. On a miss, keep the checkout and
    /// deadline while starting the original locked transaction with fresh reads.
    pub(super) async fn write_after_probe<T, S: Send + Sync>(
        &self,
        session: &str,
        state: S,
        probe: impl for<'c> FnOnce(&'c mut PgConnection, &'c S) -> Operation<'c, Option<T>> + Send,
        operation: impl for<'c> FnOnce(&'c mut PgConnection, S) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        let mut checkout = self.checkout_write(deadline).await?;
        if let Some(value) = self.pool.within(
            deadline,
            measure(Phase::Work, probe(&mut checkout.connection, &state)),
        )
        .await
        .map_err(retry_deadline)?
        .map_err(classify_before_commit)?
        {
            self.pool.put_back(checkout);
            return Ok(value);
        }
        self.write_on_checkout(&[session], checkout, deadline, move |connection| {
            operation(connection, state)
        })
        .await
    }

    pub(super) fn write_deadline(&self) -> Result<Instant, StoreError> {
        operation_deadline(self.pool.budget)
    }

    pub(super) async fn within_write<T>(
        &self, deadline: Instant, operation: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        self.pool.within(deadline, operation).await.map_err(retry_deadline)?
    }

    pub(super) async fn checkout_write(&self, deadline: Instant) -> Result<Checkout, StoreError> {
        self.pool.within(deadline, self.pool.checkout(deadline))
            .await
            .map_err(retry_deadline)?
            .map_err(classify_before_commit)
    }

    pub(super) async fn write_on_checkout<T>(
        &self,
        sessions: &[&str],
        checkout: Checkout,
        deadline: Instant,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        Box::pin(self.write_locked(sessions, None, false, None, checkout, deadline, operation)).await
    }

    /// One write transaction under the schema-wide advisory lock that
    /// serializes table creation. The only caller is `initialize_schema`:
    /// concurrent initializers of one schema queue here, and nothing else
    /// ever holds this lock, so business writers of different scopes never
    /// wait on it. Same BEGIN/COMMIT/ROLLBACK lifecycle as every other write.
    pub(super) async fn write_ddl<T>(
        &self,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        let checkout = self.checkout_write(deadline).await?;
        Box::pin(self.write_locked(&[], None, true, None, checkout, deadline, operation)).await
    }

    /// One write transaction under the fence of one next-generation creation
    /// request: BEGIN, the creation lock, then the session lock of whatever
    /// session the request currently names (so an archive or restore of that
    /// session is ordered against this retry), then the business statement;
    /// COMMIT or ROLLBACK. Same lifecycle as every other write.
    pub(super) async fn write_creation<T>(
        &self,
        fence: &str,
        locate: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, Option<String>> + Send + 'static,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let deadline = operation_deadline(self.pool.budget)?;
        let checkout = self.checkout_write(deadline).await?;
        Box::pin(self.write_locked(
            &[],
            Some(fence),
            false,
            Some(Box::new(move |connection: &mut PgConnection| Box::pin(locate(connection)))),
            checkout,
            deadline,
            operation,
        ))
        .await
    }

    /// The one write-transaction lifecycle. `creation` fences a next-generation
    /// creation request; `locate`, given with it, names the session the request
    /// currently answers to so its session lock can be taken before the business
    /// statement.
    async fn write_locked<T>(
        &self,
        sessions: &[&str],
        creation: Option<&str>,
        ddl: bool,
        locate: Option<Box<dyn FnOnce(&mut PgConnection) -> Operation<'_, Option<String>> + Send>>,
        mut checkout: Checkout,
        deadline: Instant,
        operation: impl for<'c> FnOnce(&'c mut PgConnection) -> Operation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let mut transaction = self.pool.within(
            deadline,
            measure(
                Phase::Begin,
                checkout
                    .connection
                    .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE"),
            ),
        )
        .await
        .map_err(retry_deadline)?
        .map_err(query_error)?;
        // Put the transaction body on the heap before wrapping it in the
        // deadline and shutdown futures. Debug builds otherwise stack several
        // copies of its nested SQL futures on the Tokio worker.
        let result = self.pool.within(deadline, Box::pin(async {
            measure(
                Phase::Lock,
                self.lock_write_scope(&mut transaction, sessions, creation, ddl),
            )
            .await?;
            if let Some(locate) = locate {
                // The creation fence orders writers of the request; the session
                // lock orders this retry against an archive or restore of the
                // named session, which locks by session ID. Without it a retry
                // that waited on a hot row the archive was deleting would see the
                // archived table as of its statement snapshot and create again.
                let named = measure(Phase::Work, locate(&mut transaction)).await?;
                if let Some(session_id) = named {
                    measure(Phase::Lock, self.lock_write_scope(&mut transaction, &[&session_id], None, false)).await?;
                }
            }
            measure(Phase::Work, operation(&mut transaction)).await
        }))
        .await
        .map_err(retry_deadline)?;
        match result {
            Ok(value) => {
                if Instant::now() >= deadline {
                    return Err(StoreError::Retryable(Box::new(expired_deadline())));
                }
                self.pool.within(deadline, measure(Phase::Commit, transaction.commit()))
                    .await
                    .map_err(|error| StoreError::CommitUnknown(Box::new(error)))?
                    .map_err(|error| classify_driver(error, true))?;
                self.pool.put_back(checkout);
                Ok(value)
            }
            Err(error) => {
                if matches!(self.pool.within(deadline, transaction.rollback()).await, Ok(Ok(()))) {
                    self.pool.put_back(checkout);
                }
                Err(classify_before_commit(error))
            }
        }
    }

    /// The locks one write transaction takes before its first business statement.
    /// `ddl` holds the schema-wide advisory lock that serializes table
    /// creation; it is requested only by `write_ddl`, so an ordinary writer
    /// that names no session (a product rotation, a product put) takes no
    /// scope lock at all and serializes on the row lock it takes itself.
    async fn lock_write_scope(
        &self,
        connection: &mut PgConnection,
        sessions: &[&str],
        creation: Option<&str>,
        ddl: bool,
    ) -> Result<(), StoreError> {
        // Acquire locks before the business statement takes its READ COMMITTED snapshot.
        let schema = &self.pool.schema;
        // A creation fence is taken on its own: the session ID is unknown, so
        // no session key applies, and the request key lives in another namespace.
        if let Some(fence) = creation {
            query("SELECT pg_catalog.pg_advisory_xact_lock($1, pg_catalog.hashtext($2))")
                .bind(CREATION_LOCK_NAMESPACE)
                .bind(format!("{schema}:{fence}"))
                .execute(connection)
                .await
                .map_err(query_error)?;
            return Ok(());
        }
        if ddl {
            query("SELECT pg_catalog.pg_advisory_xact_lock($1, pg_catalog.hashtext($2))")
                .bind(DDL_LOCK_NAMESPACE)
                .bind(schema.as_str())
                .execute(connection)
                .await
                .map_err(query_error)?;
            return Ok(());
        }
        if sessions.is_empty() {
            // No scope to fence: the operation serializes on row locks it
            // takes itself (a product row `FOR UPDATE`, an `ON CONFLICT`).
            // The schema-wide DDL lock is not taken here, so writers of
            // different products never queue behind one another, or behind an
            // initializer, on that lock.
            return Ok(());
        }
        if let [session] = sessions {
            query("SELECT pg_catalog.pg_advisory_xact_lock($1, pg_catalog.hashtext($2))")
                .bind(SESSION_LOCK_NAMESPACE)
                .bind(format!("{schema}:{session}"))
                .execute(connection)
                .await
                .map_err(query_error)?;
            return Ok(());
        }
        // Order the actual advisory key so even a hash collision cannot cause
        // two overlapping source/destination pairs to invert locks.
        query(
            "SELECT pg_catalog.pg_advisory_xact_lock($1, ordered.key)
             FROM (SELECT DISTINCT pg_catalog.hashtext($2 || ':' || scope.id) AS key
                       FROM unnest($3::text[]) AS scope(id)) AS ordered
                 ORDER BY ordered.key",
        )
        .bind(SESSION_LOCK_NAMESPACE)
        .bind(schema)
        .bind(sessions)
        .execute(connection)
        .await
        .map_err(query_error)?;
        Ok(())
    }
}

type Operation<'c, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'c>>;

/// The names of every top-level relation (table or index) `schema.sql` creates.
const SCHEMA_RELATIONS: &[&str] = &[
    "engine_schema", "journal", "journal_session_sequence", "journal_source_key", "session_fork_request",
    "journal_run_boundaries", "journal_run_model_step", "journal_tool_result",
    "journal_compaction_rewind", "run_source_identity", "run_input_source_position",
    "hook_boundary_position", "tool_result_identity", "compaction_receipt", "view_agent",
    "view_agent_main", "view_agent_children", "view_agent_subagent_changes",
    "view_agent_child_active", "view_agent_child_pending", "view_agent_wake_running",
    "view_agent_local_identity", "view_agent_block_deadline", "view_agent_block_inbox_wait",
    "view_agent_creation_request",
    "run_identity", "view_run_step", "view_timeline", "view_timeline_runs",
    "view_timeline_run_items", "view_timeline_mcp_warnings", "view_timeline_latest_work",
    "view_timeline_run_input", "view_timeline_revision", "view_timeline_completed",
    "view_compaction_input", "view_subagent_detail_source", "view_subagent_detail_arguments",
    "view_review_input", "view_input_result", "view_tool_state", "view_context", "inbox",
    "inbox_input_result_request", "inbox_run_intake", "inbox_hook_run",
    "inbox_compaction_intake", "inbox_wake_user", "inbox_receipt", "background_process",
    "view_process_directory", "view_process_directory_start",
    "view_process_directory_registered", "view_process_directory_page",
    "view_process_directory_changes", "view_process_directory_log", "delivery_outbox",
    "delivery_outbox_due", "delivery_outbox_group", "delivery_outbox_session",
    "delivery_outbox_wait_in", "delivery_outbox_wait_out", "products",
    "product_rotation_receipts", "archive_block", "archive_block_expiry",
    "archive_block_fork_request", "archive_block_creation_request", "lease", "lease_token",
    "lease_wake_expiry", "device_endpoint_bindings", "device_endpoint_connections",
    "device_endpoint_connections_expiry", "admin_account", "admin_session",
    "admin_session_expiry", "admin_prelogin", "admin_prelogin_expiry", "admin_request",
    "admin_audit",
];
/// The names of the two trigger functions `schema.sql` defines.
const SCHEMA_FUNCTIONS: &[&str] = &["record_run_source_identity", "remove_run_source_identity"];
/// The names of the two triggers `schema.sql` installs on `journal`.
const SCHEMA_TRIGGERS: &[&str] = &["journal_record_run_source_identity", "journal_remove_run_source_identity"];
/// Every object `schema.sql` creates. Missing objects cause startup to fail.
const SCHEMA_OBJECTS: usize = SCHEMA_RELATIONS.len() + SCHEMA_FUNCTIONS.len() + SCHEMA_TRIGGERS.len();

/// Bind a `&[&str]` constant as a PostgreSQL `text[]` literal. The names are
/// ASCII identifiers fixed at compile time, so the literal needs no escaping
/// beyond the quoting below, and no bind parameter is involved.
fn name_array(names: &'static [&'static str]) -> String {
    let mut literal = String::from("ARRAY[");
    for (index, name) in names.iter().enumerate() {
        if index > 0 {
            literal.push(',');
        }
        literal.push('\'');
        literal.push_str(name);
        literal.push('\'');
    }
    literal.push_str("]::text[]");
    literal
}

fn relations() -> String {
    name_array(SCHEMA_RELATIONS)
}

fn functions() -> String {
    name_array(SCHEMA_FUNCTIONS)
}

fn triggers() -> String {
    name_array(SCHEMA_TRIGGERS)
}

/// The object lists above are what decides whether `schema.sql` runs at all. If
/// one drifted from the file — a new index added to the DDL but not to the list —
/// a fully built database would count short, and the DDL would run on every
/// start again, quietly restoring the lock this skips. Parse the names straight
/// out of the file and hold the lists to it. Needs no database.
#[cfg(test)]
mod schema_object_names {
    use std::collections::BTreeSet;

    use super::*;

    fn names(marker: &str) -> BTreeSet<String> {
        include_str!("schema.sql")
            .lines()
            .filter_map(|line| line.trim().strip_prefix(marker))
            .map(|rest| rest.split(|boundary: char| !(boundary.is_ascii_lowercase() || boundary == '_')).next().unwrap_or_default().to_owned())
            .collect()
    }

    #[test]
    fn the_skipped_ddl_object_lists_match_schema_sql_exactly() {
        // `CREATE TABLE IF NOT EXISTS x`, `CREATE INDEX IF NOT EXISTS x` and
        // `CREATE UNIQUE INDEX IF NOT EXISTS x`, including the two locator
        // indexes inside the guarded `DO` blocks (they are indented, so the
        // line is trimmed first).
        let relation_markers = [
            "CREATE TABLE IF NOT EXISTS ",
            "CREATE INDEX IF NOT EXISTS ",
            "CREATE UNIQUE INDEX IF NOT EXISTS ",
        ];
        let relations = relation_markers.iter().flat_map(|marker| names(marker)).collect();
        let functions = names("CREATE OR REPLACE FUNCTION ");
        let triggers = names("CREATE OR REPLACE TRIGGER ");
        let listed = |list: &'static [&'static str]| list.iter().map(|name| (*name).to_owned()).collect::<BTreeSet<_>>();
        assert_eq!(listed(SCHEMA_RELATIONS), relations, "SCHEMA_RELATIONS drifted from schema.sql");
        assert_eq!(listed(SCHEMA_FUNCTIONS), functions, "SCHEMA_FUNCTIONS drifted from schema.sql");
        assert_eq!(listed(SCHEMA_TRIGGERS), triggers, "SCHEMA_TRIGGERS drifted from schema.sql");
    }

    #[test]
    fn the_array_literal_quotes_every_name_and_stays_ascii() {
        for list in [SCHEMA_RELATIONS, SCHEMA_FUNCTIONS, SCHEMA_TRIGGERS] {
            let literal = name_array(list);
            assert!(literal.starts_with("ARRAY[") && literal.ends_with("]::text[]"));
            assert_eq!(literal.matches('\'').count(), list.len() * 2, "each name is quoted once");
            // Nothing but the fixed ASCII identifiers is ever interpolated, so the
            // literal cannot carry a quote, a backslash or a non-ASCII byte.
            assert!(literal.is_ascii() && !literal.contains('\\'));
            for name in list {
                assert!(name.bytes().all(|byte| byte.is_ascii_lowercase() || byte == b'_'), "{name}");
            }
        }
    }
}

// SQLx 0.8.6's pool pings each connection on return. These ports already read the
// server's ReadyForQuery before a confirmed return. Keep just bounded checkouts
// and idle sockets here, without another network round trip or background ping.
struct Connections {
    options: PgConnectOptions,
    alternatives: Vec<PgConnectOptions>,
    schema: String,
    database: String,
    namespace: String,
    budget: Duration,
    probe_slot: Arc<Semaphore>,
    max_connections: NonZeroU32,
    capacity: Arc<Semaphore>,
    ordinary_waiters: Semaphore,
    idle: Mutex<Vec<PgConnection>>,
    closing: watch::Sender<bool>,
}

enum Queue {
    Ordinary,
    Watermarks,
}

pub(super) struct Checkout {
    // On cancellation the driver socket drops before the permit. PostgreSQL
    // discards any uncommitted work and releases its transaction locks.
    connection: PgConnection,
    _permit: Arc<OwnedSemaphorePermit>,
    // End the hold after the socket is returned or dropped and the slot is released.
    _timing: Span,
}

impl Connections {
    async fn within<T>(&self, deadline: Instant, operation: impl Future<Output = T>) -> Result<T, StoreError> {
        if Instant::now() >= deadline {
            return Err(StoreError::backend(expired_deadline()));
        }
        let mut closing = self.closing.subscribe();
        // Keep one pinned copy of the SQL future. The select branches borrow
        // it, so the debug build does not copy it into the selection state.
        let mut timed = std::pin::pin!(timeout_at(deadline, operation));
        tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => Err(StoreError::ConnectionLost),
            result = &mut timed => result.map_err(StoreError::backend),
        }
    }

    async fn checkout(&self, deadline: Instant) -> Result<Checkout, StoreError> {
        self.checkout_in(deadline, Queue::Ordinary).await
    }

    async fn checkout_in(&self, deadline: Instant, queue: Queue) -> Result<Checkout, StoreError> {
        let (connection, permit) = {
            let _timing = span(Phase::Checkout);
            // Limit only the number of ordinary waiters in the final FIFO, not the
            // number of sockets they can use. Watermark batches already have a
            // bounded admission gate and must not queue behind an entire Run burst.
            let waiting = match queue {
                Queue::Ordinary => Some(measure(Phase::CheckoutQueue, self.ordinary_waiters.acquire()).await.map_err(StoreError::backend)?),
                Queue::Watermarks => None,
            };
            let permit = Arc::new(measure(Phase::CheckoutSlot, self.capacity.clone().acquire_owned()).await.map_err(StoreError::backend)?);
            drop(waiting);
            let idle = self
                .idle
                .lock()
                .expect("idle connection pool poisoned")
                .pop();
            let connection = match idle {
                Some(connection) => connection,
                None => self.open_pinned_connection(
                    &self.options, &self.alternatives, deadline, permit.clone(),
                ).await?,
            };
            (connection, permit)
        };
        Ok(Checkout {
            connection,
            _permit: permit,
            _timing: span(Phase::Hold),
        })
    }

    async fn open_pinned_connection(
        &self,
        primary: &PgConnectOptions,
        alternatives: &[PgConnectOptions],
        deadline: Instant,
        slot: Arc<OwnedSemaphorePermit>,
    ) -> Result<PgConnection, StoreError> {
        let (connection, _, database) = open_endpoints(
            primary, alternatives, Some(&self.schema), deadline, Some(slot),
        ).await?;
        if database != self.database {
            return Err(StoreError::UnsupportedDatabase);
        }
        Ok(connection)
    }

    fn put_back(&self, checkout: Checkout) {
        let mut idle = self.idle.lock().expect("idle connection pool poisoned");
        if !*self.closing.borrow() {
            idle.push(checkout.connection);
        }
    }
}

fn with_limits(options: PgConnectOptions, budget: Duration) -> PgConnectOptions {
    // Client timeouts also cover connecting and getting a slot. Server-side
    // limits bound SQL if the network stops delivering responses.
    let millis = budget.as_millis().clamp(1, i32::MAX as u128);
    options.disable_statement_logging().options([
        ("statement_timeout", millis),
        ("lock_timeout", millis),
        ("idle_in_transaction_session_timeout", millis),
    ])
}

async fn open_endpoints(
    primary: &PgConnectOptions,
    alternatives: &[PgConnectOptions],
    schema: Option<&str>,
    deadline: Instant,
    slot: Option<Arc<OwnedSemaphorePermit>>,
) -> Result<(PgConnection, String, String), StoreError> {
    let mut last_error = None;
    for options in std::iter::once(primary).chain(alternatives) {
        if Instant::now() >= deadline {
            return Err(StoreError::backend(expired_deadline()));
        }
        match open_connection(options, schema, deadline, slot.clone()).await {
            Ok(connection) => return Ok(connection),
            Err(error) if can_try_next_endpoint(&error) => last_error = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or(StoreError::UnsupportedDatabase))
}

fn can_try_next_endpoint(error: &StoreError) -> bool {
    match error {
        StoreError::Retryable(_) => true,
        StoreError::Backend(error) => error
            .downcast_ref::<sqlx_core::Error>()
            .is_some_and(|error| matches!(error, sqlx_core::Error::Io(io)
                if io.kind() == io::ErrorKind::NotFound)),
        _ => false,
    }
}

async fn open_connection(
    options: &PgConnectOptions,
    schema: Option<&str>,
    deadline: Instant,
    slot: Option<Arc<OwnedSemaphorePermit>>,
) -> Result<(PgConnection, String, String), StoreError> {
    let host = options.get_host();
    let mut connection = if options.get_socket().is_some() || host.starts_with('/')
        || host.parse::<IpAddr>().is_ok() || !cfg!(any(target_os = "macos", target_os = "linux"))
    {
        PgConnection::connect_with(options).await.map_err(query_error)?
    } else {
        let addresses = resolver::resolve(host, options.get_port(), deadline, slot.clone())
            .await.map_err(|error| query_error(sqlx_core::Error::Io(error)))?;
        let socket = TcpStream::connect(addresses.as_slice()).await
            .map_err(|error| query_error(sqlx_core::Error::Io(error)))?;
        socket.set_nodelay(true).map_err(StoreError::backend)?;
        PgConnection::connect_with_socket(options, socket).await.map_err(query_error)?
    };
    let (schema, database, _) = query_as::<Postgres, (String, String, String)>(
        "WITH selected AS (
             SELECT COALESCE($1, pg_catalog.current_schema()::pg_catalog.text) AS name
         )
         SELECT name, pg_catalog.current_database()::pg_catalog.text,
                pg_catalog.set_config('search_path', pg_catalog.quote_ident(name) || ', pg_temp', false)
         FROM selected WHERE EXISTS (
             SELECT 1 FROM pg_catalog.pg_namespace AS n
             WHERE n.nspname = selected.name AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
         )",
    )
    .bind(schema)
    .fetch_optional(&mut connection)
    .await
    .map_err(query_error)?
    .ok_or(StoreError::UnsupportedDatabase)?;
    Ok((connection, schema, database))
}

fn storage_namespace(options: &PgConnectOptions, database: &str, schema: &str) -> String {
    use std::{
        fmt::Write as _,
        net::IpAddr,
        path::{Path, PathBuf},
    };

    let host = options.get_host();
    let socket = options
        .get_socket()
        .map(PathBuf::as_path)
        .or_else(|| host.starts_with('/').then(|| Path::new(host)));
    let (transport, address) = if let Some(socket) = socket {
        let path = std::path::absolute(socket).unwrap_or_else(|_| socket.to_owned());
        let path = path.components().collect::<PathBuf>();
        ("unix", path.to_string_lossy().into_owned())
    } else {
        let address = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .map_or_else(|_| host.to_ascii_lowercase(), |address| address.to_string());
        ("tcp", address)
    };
    let mut namespace = String::from("postgresql/storage/v1:");
    let port = options.get_port().to_string();
    for field in [transport, address.as_str(), port.as_str(), database, schema] {
        write!(&mut namespace, "{}:{field}", field.len()).expect("formatting into String");
    }
    namespace
}

fn deployment_namespace(
    primary: &PgConnectOptions,
    alternatives: &[PgConnectOptions],
    database: &str,
    schema: &str,
) -> String {
    use std::fmt::Write as _;

    let mut endpoints: Vec<_> = std::iter::once(primary).chain(alternatives)
        .map(|options| storage_namespace(options, database, schema))
        .collect();
    endpoints.sort_unstable();
    endpoints.dedup();
    if endpoints.len() == 1 {
        return endpoints.pop().expect("single endpoint");
    }
    let mut namespace = String::from("postgresql/storage/endpoints/v1:");
    for endpoint in endpoints {
        write!(&mut namespace, "{}:{endpoint}", endpoint.len()).expect("formatting into String");
    }
    namespace
}

fn operation_deadline(budget: Duration) -> Result<Instant, StoreError> {
    Instant::now().checked_add(budget).ok_or_else(|| {
        StoreError::backend(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PostgreSQL operation budget is too large",
        ))
    })
}

async fn within<T>(deadline: Instant, future: impl Future<Output = T>) -> Result<T, StoreError> {
    if Instant::now() >= deadline {
        return Err(StoreError::backend(expired_deadline()));
    }
    timeout_at(deadline, future)
        .await
        .map_err(StoreError::backend)
}

fn expired_deadline() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "PostgreSQL operation deadline expired",
    )
}

// Only the explicit clock wrappers pass an error into this conversion.
fn retry_deadline(error: StoreError) -> StoreError {
    match error {
        StoreError::Backend(timeout) => StoreError::Retryable(timeout),
        error => error,
    }
}

fn classify_before_commit(error: StoreError) -> StoreError {
    match error {
        StoreError::Backend(cause) => match cause.downcast::<sqlx_core::error::Error>() {
            Ok(driver) => query_error(*driver),
            Err(cause) => StoreError::Backend(cause),
        },
        error => error,
    }
}

pub(super) fn query_error(error: sqlx_core::error::Error) -> StoreError {
    classify_driver(error, false)
}

fn classify_driver(error: sqlx_core::error::Error, committing: bool) -> StoreError {
    use sqlx_core::error::Error;

    if let Some(code) = error.as_database_error().and_then(|error| error.code()) {
        // Only SQLSTATE is exposed. Server diagnostics can embed business data.
        let message = Box::new(io::Error::other(format!("PostgreSQL SQLSTATE {code}")));
        let disconnect =
            code.starts_with("08") || matches!(code.as_ref(), "57P01" | "57P02" | "25P03");
        if committing && (disconnect || code == "40003") {
            return StoreError::CommitUnknown(message);
        }
        if disconnect
            || matches!(
                code.as_ref(),
                "40001" | "40P01" | "55P03" | "57014" | "57P03"
            )
        {
            return StoreError::Retryable(message);
        }
        return StoreError::Backend(message);
    }
    match error {
        transport @ (Error::Io(_) | Error::Protocol(_)) if committing => {
            StoreError::CommitUnknown(Box::new(transport))
        }
        Error::Io(cause)
            if matches!(
                cause.kind(),
                io::ErrorKind::TimedOut
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::NotConnected
            ) =>
        {
            StoreError::Retryable(Box::new(cause))
        }
        error => StoreError::backend(error),
    }
}

async fn backfill_metrics(conn: &mut sqlx_postgres::PgConnection, update_card: &str) -> Result<(), StoreError> {
    use sqlx_core::{query::query, query_as::query_as};
    let agents = query_as::<_, (String, String, String)>(
        "SELECT product_id, session_id, agent_id FROM view_agent",
    ).fetch_all(&mut *conn).await.map_err(StoreError::backend)?;
    for (product, session, agent) in agents {
        let mut history_metrics = crate::store::model_metrics::MetricHistory::default();
        let mut seq = 0_i64;
        loop {
            let calls = query_as::<_, (i64, String, String)>(
                "SELECT seq, run_id, content FROM journal
                 WHERE product_id=$1 AND session_id=$2 AND agent_id=$3 AND seq > $4
                 AND type='model.call' AND NOT imported AND run_id IS NOT NULL ORDER BY seq LIMIT 16",
            ).bind(&product).bind(&session).bind(&agent).bind(seq)
                .fetch_all(&mut *conn).await.map_err(StoreError::backend)?;
            let done = calls.len() < 16;
            for (next, run, content) in calls {
                history_metrics.replay(&run, &content)?;
                seq = next;
            }
            if done { break; }
        }
        for (run, usage) in history_metrics.runs {
            query(update_card).bind(usage.to_string()).bind(&product).bind(&session).bind(&agent).bind(run)
                .execute(&mut *conn).await.map_err(StoreError::backend)?;
        }
        query("UPDATE view_agent SET model_metrics=$1 WHERE product_id=$2 AND session_id=$3 AND agent_id=$4")
            .bind(history_metrics.metrics.encode()?).bind(product).bind(session).bind(agent)
            .execute(&mut *conn).await.map_err(StoreError::backend)?;
    }
    Ok(())
}
