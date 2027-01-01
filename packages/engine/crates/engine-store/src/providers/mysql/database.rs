use crate::providers::migration::{self, Action};
use std::{
    fmt,
    future::Future,
    io,
    net::IpAddr,
    num::NonZeroU32,
    ops::{Deref, DerefMut},
    sync::{Arc, atomic::{AtomicUsize, Ordering}},
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};
use sqlx_core::{
    Url,
    connection::{ConnectOptions, Connection},
    error::Error as SqlxError,
    executor::Executor,
    pool::{Pool, PoolConnection, PoolOptions},
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
    row::Row,
};
use sqlx_mysql::{MySql, MySqlConnectOptions, MySqlConnection, MySqlDatabaseError};
use tokio::{runtime::Handle, sync::Semaphore, time::timeout};

use super::{
    config_provenance::ProvenanceCheck,
    lease::LeaseCheck,
    run::StepCheck,
    observe::{publications::PublicationRead, parents::{DirectoryRead, ParentCheck}, resume::ResumeRead},
};
use read_batch::ReadBatcher;

#[path = "read_batch.rs"]
pub(super) mod read_batch;

#[cfg(feature = "database-contract-tests")]
use crate::bench_sql::{Span, span};
use crate::{
    bench_sql::{Phase, measure},
    providers::DEFAULT_STATEMENT_CACHE_SIZE,
    store::StoreError,
};

const SCHEMA: &str = include_str!("schema.sql");
const PROBE_BUDGET: Duration = Duration::from_secs(2);

// Approximate numeric coercion returns a DOUBLE rather than a DECIMAL. The connection
// pins time_zone to UTC, so UNIX_TIMESTAMP interprets UTC_TIMESTAMP on the same axis.
macro_rules! db_now {
    () => {
        "(UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 0E0)"
    };
}
pub(super) use db_now;

#[cfg(feature = "database-contract-tests")]
macro_rules! comparison_offset {
    () => { " + (COALESCE(@anywhere_test_clock_offset_s, 0) + 0E0)" };
}
#[cfg(not(feature = "database-contract-tests"))]
macro_rules! comparison_offset {
    () => { "" };
}
pub(super) use comparison_offset;

macro_rules! comparison_now {
    () => {
        concat!("(", $crate::providers::mysql::database::db_now!(),
            $crate::providers::mysql::database::comparison_offset!(), ")")
    };
}
pub(super) use comparison_now;

/// Pooled MySQL provider. Clones share the same connection cap.
#[derive(Clone)]
pub struct MysqlProvider {
    pool: Pool<MySql>,
    probe_slot: Arc<Semaphore>,
    pub(super) deliveries: Arc<super::run::DeliveryQueue>,
    pub(super) starts: Arc<super::run::StartQueue>,
    pub(super) closes: Arc<super::commit::CloseQueue>,
    pub(super) watermark_batcher: Arc<ReadBatcher<crate::store::observe::WatermarkCheck>>,
    pub(super) step_batcher: Arc<ReadBatcher<StepCheck>>,
    pub(super) lease_batcher: Arc<ReadBatcher<LeaseCheck>>,
    pub(super) publication_batcher: Arc<ReadBatcher<PublicationRead>>,
    pub(super) resume_batcher: Arc<ReadBatcher<ResumeRead>>,
    pub(super) directory_batcher: Arc<ReadBatcher<DirectoryRead>>,
    pub(super) parent_batcher: Arc<ReadBatcher<ParentCheck>>,
    pub(super) provenance_batcher: Arc<ReadBatcher<ProvenanceCheck>>,
    packet_limit: Arc<AtomicUsize>,
    database: String,
    budget: Duration,
    lock_seconds: i64,
    /// CF-30: the mask builder and its bounded memo, shared by every clone.
    pub(super) masks: crate::store::step_mask::MaskState,
}

impl MysqlProvider {
    /// Contract counters must include the asynchronous named-lock cleanup.
    #[cfg(feature = "database-contract-tests")]
    #[doc(hidden)]
    pub fn test_pool_is_idle(&self) -> bool {
        self.pool.num_idle() == self.pool.size() as usize
    }

    /// Contract tests can sample Performance Schema after MySQL has finished
    /// recording each connection's last statement. COM_PING is outside the
    /// SQL statement counts. Keep each checkout until all have been pinged
    /// so a pool with multiple connections cannot hand us the same one twice.
    #[cfg(feature = "database-contract-tests")]
    #[doc(hidden)]
    pub async fn test_flush_statement_counters(&self) -> Result<(), StoreError> {
        self.bounded(async {
            let count = self.pool.size();
            let mut checked = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let mut conn = self.checkout().await?;
                conn.ping().await.map_err(backend)?;
                conn.return_mode = ReturnMode::Clean;
                checked.push(conn);
            }
            Ok(())
        }).await
    }

    /// Contract-test fixture only. The next commit group this provider opens
    /// stays open until `members` requests have joined it, so commits a test
    /// fires together form one physical batch on every host instead of only
    /// where each peer is polled inside its leader's checkout. The hold shapes
    /// that one group; its leader's deadline releases a group that never fills.
    #[cfg(feature = "database-contract-tests")]
    #[doc(hidden)]
    pub fn hold_next_commit_group(&self, members: usize) {
        self.closes.hold_next(members);
    }

    /// Connect using a normalized MySQL URL. Connection options stay in memory.
    pub async fn connect_dsn(
        dsn: &str,
        max_connections: NonZeroU32,
        budget: Duration,
    ) -> Result<Self, StoreError> {
        Self::connect_dsn_with_pool(dsn, 0, max_connections, budget, DEFAULT_STATEMENT_CACHE_SIZE).await
    }

    /// Connect using a normalized URL and open the minimum business pool within `budget`.
    pub async fn connect_dsn_with_pool(
        dsn: &str,
        min_connections: u32,
        max_connections: NonZeroU32,
        budget: Duration,
        statement_cache_size: usize,
    ) -> Result<Self, StoreError> {
        let url = Url::parse(dsn).map_err(|_| invalid_dsn())?;
        if url.scheme() != "mysql" || !url.has_host() {
            return Err(invalid_dsn());
        }
        let options = MySqlConnectOptions::from_url(&url).map_err(|_| invalid_dsn())?;
        Self::connect_with_pool(options, min_connections, max_connections, budget, statement_cache_size, 0.0).await
    }

    /// Connect to the explicitly selected, existing database without creating tables.
    pub async fn connect(
        options: MySqlConnectOptions,
        max_connections: NonZeroU32,
        budget: Duration,
    ) -> Result<Self, StoreError> {
        Self::connect_with_pool(options, 0, max_connections, budget, DEFAULT_STATEMENT_CACHE_SIZE, 0.0).await
    }

    /// Create an isolated test pool whose comparisons use a shifted database clock.
    #[cfg(feature = "database-contract-tests")]
    pub async fn connect_with_test_clock_offset(
        options: MySqlConnectOptions,
        max_connections: NonZeroU32,
        budget: Duration,
        seconds: f64,
    ) -> Result<Self, StoreError> {
        if !seconds.is_finite() {
            return Err(StoreError::backend(io::Error::new(
                io::ErrorKind::InvalidInput, "invalid test clock offset",
            )));
        }
        Self::connect_with_pool(options, 0, max_connections, budget, DEFAULT_STATEMENT_CACHE_SIZE, seconds).await
    }

    async fn connect_with_pool(
        options: MySqlConnectOptions,
        min_connections: u32,
        max_connections: NonZeroU32,
        budget: Duration,
        statement_cache_size: usize,
        _clock_offset_s: f64,
    ) -> Result<Self, StoreError> {
        if min_connections > max_connections.get() {
            return Err(StoreError::backend(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MySQL minimum pool size exceeds its connection cap",
            )));
        }
        if options.get_database().is_none_or(str::is_empty) {
            return Err(StoreError::UnsupportedDatabase);
        }
        if budget.is_zero() || Instant::now().checked_add(budget).is_none() {
            return Err(StoreError::backend(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid MySQL operation budget",
            )));
        }
        let lock_seconds = budget
            .as_secs()
            .saturating_add(u64::from(budget.subsec_nanos() != 0))
            .clamp(1, 30) as i64;
        let settings = format!(
            "SET SESSION transaction_isolation = 'READ-COMMITTED',
                         lock_wait_timeout = {lock_seconds},
                         innodb_lock_wait_timeout = {lock_seconds},
                         sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION',
                         foreign_key_checks = 1, completion_type = 0, autocommit = 1;
             SELECT CAST(@@SESSION.max_allowed_packet AS UNSIGNED) AS packet_limit"
        );
        let options = options
            .charset("utf8mb4")
            .collation("utf8mb4_0900_ai_ci")
            .set_names(true)
            .timezone("+00:00".to_owned())
            .statement_cache_capacity(statement_cache_size)
            .disable_statement_logging();
        let packet_limit = Arc::new(AtomicUsize::new(usize::MAX));
        let connection_packet_limit = Arc::clone(&packet_limit);
        within_budget(budget, async {
            let pool = PoolOptions::<MySql>::new()
                .min_connections(min_connections)
                .max_connections(max_connections.get())
                .acquire_timeout(budget)
                // The release hook confirms drained protocol replies or discards the socket.
                .test_before_acquire(false)
                .after_connect(move |conn, _| {
                    let settings = settings.clone();
                    let packet_limit = Arc::clone(&connection_packet_limit);
                    Box::pin(async move {
                        let rows = conn.fetch_all(raw_sql(&settings)).await?;
                        let limit: u64 = rows.first().ok_or_else(|| {
                            SqlxError::Protocol("MySQL connection omitted its packet limit".into())
                        })?.try_get("packet_limit")?;
                        let limit = usize::try_from(limit).map_err(|_| {
                            SqlxError::Protocol("MySQL connection reported an oversized packet limit".into())
                        })?;
                        packet_limit.fetch_min(limit, Ordering::AcqRel);
                        #[cfg(feature = "database-contract-tests")]
                        if _clock_offset_s != 0.0 {
                            sqlx_core::query::query("SET @anywhere_test_clock_offset_s = ?")
                                .bind(_clock_offset_s).execute(&mut *conn).await?;
                        }
                        Ok(())
                    })
                })
                .after_release_ready(|conn, _| Box::pin(after_release(conn)))
                .connect_with(options)
                .await
                .map_err(backend)?;
            let mut conn = checkout(&pool, budget).await?;
            // GET_LOCK names are server-wide and database names can be case-insensitive.
            let database = query_scalar::<MySql, Option<String>>(
                "SELECT CASE WHEN @@lower_case_table_names = 0 THEN DATABASE()
                             ELSE LOWER(DATABASE()) END",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(backend)?
            .filter(|name| !name.is_empty())
            .ok_or(StoreError::UnsupportedDatabase)?;
            conn.finish_autocommit_read().await?;
            Ok(Self {
                pool,
                probe_slot: Arc::new(Semaphore::new(1)),
                deliveries: Arc::new(super::run::DeliveryQueue::new(max_connections.get())),
                starts: Arc::new(super::run::StartQueue::new(max_connections.get())),
                closes: Arc::new(super::commit::CloseQueue::new(max_connections.get())),
                watermark_batcher: Arc::new(ReadBatcher::for_observers(max_connections.get())),
                step_batcher: Arc::default(),
                lease_batcher: Arc::default(),
                directory_batcher: Arc::default(),
                parent_batcher: Arc::default(),
                publication_batcher: Arc::default(),
                resume_batcher: Arc::default(),
                provenance_batcher: Arc::default(),
                packet_limit,
                database,
                budget,
                lock_seconds,
                masks: crate::store::step_mask::MaskState::new(),
            })
        })
        .await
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

    /// Check the database over a dedicated connection. Concurrent callers fail fast.
    /// The two-second budget covers connection setup and the actual SELECT 1 response.
    pub async fn probe(&self) -> bool {
        let Ok(_slot) = self.probe_slot.try_acquire() else {
            return false;
        };
        let options = self
            .pool
            .connect_options()
            .as_ref()
            .clone()
            .set_names(false)
            .timezone(None)
            .pipes_as_concat(false)
            .no_engine_substitution(false);
        let attempt = async {
            let mut conn = MySqlConnection::connect_with(&options).await?;
            conn.fetch_one(raw_sql("SELECT 1"))
                .await?
                .try_get::<i64, _>(0)
        };
        // The connection is owned by the timed future. Timeout and cancellation
        // drop its socket before the probe slot is returned.
        matches!(timeout(PROBE_BUDGET, attempt).await, Ok(Ok(1)))
    }

    /// Credential-free installation identity for scoping the shared message bus.
    pub fn message_bus_namespace(&self) -> String {
        message_bus_namespace(&self.pool.connect_options(), &self.database)
    }

    /// Only a completely empty namespace can be initialized by service startup.
    pub async fn initialize_schema(&self) -> Result<(), StoreError> {
        self.schema_action(Action::Start).await.map(|_| ())
    }

    pub async fn offline_database(&self, upgrade: bool) -> Result<Option<i32>, StoreError> {
        self.schema_action(if upgrade { Action::Upgrade } else { Action::Status }).await
    }

    async fn schema_action(&self, action: Action) -> Result<Option<i32>, StoreError> {
        // Contract tests build many fresh databases at once. The operation budget below
        // also bounds this DDL, and it is the same value as `innodb_lock_wait_timeout`.
        // Waiting for other tests' DDL inside that budget makes a quiet schema init look
        // timed out. The gate is outside the budget: one test builds tables, the rest wait
        // on a server-wide lock, and the lock wait for leases stays unchanged.
        #[cfg(feature = "database-contract-tests")]
        let _schema_gate = TestSchemaGate::acquire(&self.pool).await?;
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let name = lock_name("schema", &self.database, "");
            take_lock(&mut conn, &name, self.lock_seconds).await?;
            let (objects, markers): (i64, i64) = query_as(
                "SELECT COUNT(*), COUNT(CASE WHEN TABLE_NAME = 'engine_schema' AND TABLE_TYPE = 'BASE TABLE' THEN 1 END)
                     FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()",
            ).fetch_one(&mut *conn).await.map_err(backend)?;
            if objects == 0 {
                if action != Action::Start { return Ok(None); }
                (&mut *conn).execute(raw_sql(SCHEMA)).await.map_err(backend)?;
            } else if markers != 1 {
                return Err(StoreError::UnsupportedDatabase);
            }
            let version: i32 = query_scalar("SELECT version FROM engine_schema WHERE singleton = 1")
                .fetch_one(&mut *conn).await.map_err(backend)?;
            if action == Action::Status { return Ok(Some(version)); }
            if action == Action::Upgrade {
                for step in migration::pending(version, migration::STEPS)? {
                    if step.from == 4 {
                        backfill_metrics(&mut *conn, step.mysql).await?;
                    } else {
                        (&mut *conn).execute(raw_sql(step.mysql)).await.map_err(backend)?;
                    }
                    if step.from == 6 {
                        // SQLx decodes binary-collated identifiers as bytes. Keep
                        // DISTINCT binary and convert only the final result columns.
                        let owners = format!(
                            "SELECT product_id COLLATE utf8mb4_0900_ai_ci, session_id COLLATE utf8mb4_0900_ai_ci,
                                    agent_id COLLATE utf8mb4_0900_ai_ci FROM ({}) AS owners",
                            migration::ARCHIVE_AGENTS,
                        );
                        migration::backfill_archives!(&mut *conn, &owners, "?", "?", "?", "?");
                    }
                    let changed = sqlx_core::query::query("UPDATE engine_schema SET version = ? WHERE singleton = 1 AND version = ?")
                        .bind(step.from + 1).bind(step.from).execute(&mut *conn).await.map_err(backend)?;
                    if changed.rows_affected() != 1 { return Err(StoreError::UnsupportedDatabase); }
                }
            } else if version != migration::VERSION {
                return Err(StoreError::UnsupportedDatabase);
            }
            let binding_columns: i64 = query_scalar(
                "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE()
                 AND table_name = 'device_endpoint_bindings' AND column_name IN ('binding_kind','reconnect_digest')",
            ).fetch_one(&mut *conn).await.map_err(backend)?;
            if binding_columns != 2 { return Err(StoreError::UnsupportedDatabase); }
            let required: i64 = query_scalar(
                "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
                 AND TABLE_TYPE = 'BASE TABLE' AND TABLE_NAME IN ('journal','run_source_identity','hook_boundary_position','compaction_receipt',
                    'tool_result_identity','view_agent','run_identity','view_run_step',
                    'view_timeline','view_compaction_input','view_subagent_detail_source','view_review_input',
                    'view_input_result','view_tool_state','view_context','inbox',
                    'inbox_receipt','products','product_rotation_receipts','archive_block',
                    'lease','device_endpoint_bindings','device_endpoint_connections','delivery_order',
                    'delivery_outbox','background_process','view_process_directory','admin_account',
                    'admin_session','admin_prelogin','admin_request','admin_audit',
                    'engine_schema')",
            ).fetch_one(&mut *conn).await.map_err(backend)?;
            if required != 33 { return Err(StoreError::UnsupportedDatabase); }
            let current: bool = sqlx_core::query_scalar::query_scalar(
                "SELECT NOT EXISTS (SELECT 1 FROM information_schema.TABLES
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent')
                 OR (EXISTS (SELECT 1 FROM information_schema.TABLES
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_input_result')
                 AND (SELECT COUNT(*) = 2 AND SUM(CASE WHEN (SEQ_IN_INDEX, COLUMN_NAME) IN
                       ((1, 'product_id'), (2, 'request_id')) AND SUB_PART IS NULL THEN 1 ELSE 0 END) = 2
                     FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'product_rotation_receipts'
                       AND INDEX_NAME = 'PRIMARY')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                      WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN ('view_agent', 'archive_block')
                        AND COLUMN_NAME = 'creation_content_digest' AND COLUMN_TYPE = 'binary(32)')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                      WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'archive_block'
                        AND COLUMN_NAME = 'is_main' AND DATA_TYPE = 'tinyint' AND IS_NULLABLE = 'NO')
                 -- BL-30: the agent name column, nullable for every row written before it.
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                      WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                        AND COLUMN_NAME IN ('model_metrics','compaction_archives') AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES')
                     AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                      WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                        AND COLUMN_NAME = 'agent_name' AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'step_recovery' AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_run_step'
                       AND (COLUMN_NAME, COLUMN_TYPE) IN
                         (('approval_config', 'longtext'), ('approval_config_digest', 'varchar(190)')))
                 AND EXISTS (SELECT 1 FROM information_schema.TABLES
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_compaction_input')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'run_source_identity'
                       AND COLUMN_NAME = 'batch_digest' AND COLUMN_TYPE = 'binary(32)')
                 AND (SELECT COUNT(*) = 6 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'run_source_identity'
                       AND COLUMN_NAME IN ('block_call_id', 'block_kind', 'consumed_at', 'delivery_digest',
                                   'creation_digest', 'creation_format_version'))
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'compaction_receipt'
                       AND COLUMN_NAME = 'result_digest' AND COLUMN_TYPE = 'binary(32)' AND IS_NULLABLE = 'NO')
                 AND (SELECT COUNT(*) = 5 FROM information_schema.TRIGGERS
                     WHERE TRIGGER_SCHEMA = DATABASE() AND EVENT_OBJECT_TABLE = 'journal'
                       AND TRIGGER_NAME IN ('journal_record_run_source_identity', 'journal_remove_run_source_identity',
                                            'journal_record_tool_result_identity', 'journal_remove_tool_result_identity',
                                            'journal_record_hook_boundary_position'))
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'run_source_identity'
                       AND INDEX_NAME = 'run_input_source_position')
                 AND EXISTS (SELECT 1 FROM information_schema.TABLES
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'hook_boundary_position')
                 AND (SELECT COUNT(*) = 4 AND SUM(CASE WHEN (SEQ_IN_INDEX, COLUMN_NAME) IN
                       ((1, 'product_id'), (2, 'session_id'), (3, 'agent_id'), (4, 'call_id'))
                       AND SUB_PART IS NULL THEN 1 ELSE 0 END) = 4
                     FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'tool_result_identity'
                       AND INDEX_NAME = 'PRIMARY')
                 AND EXISTS (SELECT 1 FROM information_schema.TABLES
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_review_input')
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_subagent_detail_source'
                       AND INDEX_NAME = 'view_subagent_detail_arguments')
                 AND (SELECT COUNT(*) = 3 AND SUM(CASE WHEN (SEQ_IN_INDEX, COLUMN_NAME) IN
                       ((1, 'product_id'), (2, 'session_id'), (3, 'run_id'))
                       AND SUB_PART IS NULL THEN 1 ELSE 0 END) = 3
                     FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'run_identity'
                       AND INDEX_NAME = 'PRIMARY')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME IN ('environment_notice_step', 'rewind_seq')
                       AND COLUMN_TYPE = 'bigint' AND IS_NULLABLE = 'YES')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME IN ('process_directory_rev', 'process_directory_generation')
                       AND COLUMN_TYPE = 'bigint' AND IS_NULLABLE = 'NO')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'subagent_change_rev' AND COLUMN_TYPE = 'bigint'
                       AND IS_NULLABLE = 'NO' AND COLUMN_DEFAULT = '0')
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND INDEX_NAME = 'view_agent_subagent_changes'
                     GROUP BY INDEX_NAME
                     HAVING COUNT(*) = 5 AND COUNT(SUB_PART) = 0
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 1 THEN COLUMN_NAME END) = 'product_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 2 THEN COLUMN_NAME END) = 'session_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 3 THEN COLUMN_NAME END) = 'parent_agent_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 4 THEN COLUMN_NAME END) = 'subagent_change_rev'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 5 THEN COLUMN_NAME END) = 'agent_id')
                 -- The lease claim's owner read looks the agent up by (session_id, agent_id)
                 -- with no product to narrow on. Name the exact key so an index rebuilt on
                 -- another column order is refused instead of degrading every claim.
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND INDEX_NAME = 'view_agent_local_identity'
                     GROUP BY INDEX_NAME
                     HAVING COUNT(*) = 3 AND COUNT(SUB_PART) = 0
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 1 THEN COLUMN_NAME END) = 'session_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 2 THEN COLUMN_NAME END) = 'agent_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 3 THEN COLUMN_NAME END) = 'product_id')
                 AND (SELECT COUNT(DISTINCT INDEX_NAME) = 2 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND INDEX_NAME IN ('view_agent_child_active', 'view_agent_child_pending'))
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'inbox'
                       AND INDEX_NAME = 'inbox_input_result_request')
                 AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'subagent_result_public')
                 AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_context'
                       AND COLUMN_NAME = 'public_output')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'answer_seq' AND DATA_TYPE = 'bigint' AND IS_NULLABLE = 'YES')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'background_process'
                       AND COLUMN_NAME IN ('command', 'cwd') AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_process_directory'
                       AND COLUMN_NAME IN ('command', 'cwd') AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES'))",
            ).fetch_one(&mut *conn).await.map_err(backend)?;
            if !current {
                return Err(StoreError::UnsupportedDatabase);
            }
            let (column, creation, session_sequence, tool_state, process_directory):
                (bool, bool, bool, bool, bool) = query_as(
                "SELECT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'inbox' AND COLUMN_NAME = 'input_format')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'context_archive_seq' AND COLUMN_TYPE = 'bigint' AND IS_NULLABLE = 'NO'),
                        EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent' AND INDEX_NAME = 'view_agent_creation_request')
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'archive_block' AND INDEX_NAME = 'archive_block_creation_request'),
                        EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'journal_head' AND COLUMN_TYPE = 'bigint')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'inherited_subagents' AND COLUMN_TYPE = 'longtext')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'config_sources' AND DATA_TYPE = 'json' AND IS_NULLABLE = 'NO')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'subagent_result' AND DATA_TYPE = 'longtext')
                 AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'subagent_result_public')
                 AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_context'
                       AND COLUMN_NAME = 'public_output')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'answer_seq' AND DATA_TYPE = 'bigint' AND IS_NULLABLE = 'YES')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'dispatch_run' AND DATA_TYPE = 'json')
                 AND (SELECT count(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME IN ('first_round_started_at', 'first_round_finished_at')
                       AND DATA_TYPE = 'double')
                 AND EXISTS (SELECT 1 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND COLUMN_NAME = 'last_input_at' AND DATA_TYPE = 'double' AND IS_NULLABLE = 'YES')
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'journal'
                       AND INDEX_NAME = 'journal_session_sequence'
                     GROUP BY INDEX_NAME
                     HAVING COUNT(*) = 3 AND MAX(NON_UNIQUE) = 0 AND COUNT(SUB_PART) = 0
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 1 THEN COLUMN_NAME END) = 'product_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 2 THEN COLUMN_NAME END) = 'session_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 3 THEN COLUMN_NAME END) = 'seq')
                 AND EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                       AND INDEX_NAME = 'view_agent_session_fence' AND SEQ_IN_INDEX = 1
                       AND COLUMN_NAME = 'main_session_id' AND SUB_PART IS NULL),
                        EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_tool_state'
                       AND INDEX_NAME = 'view_tool_state_identity'
                     GROUP BY INDEX_NAME
                     HAVING COUNT(*) = 4 AND MAX(NON_UNIQUE) = 0 AND COUNT(SUB_PART) = 0
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 1 THEN COLUMN_NAME END) = 'product_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 2 THEN COLUMN_NAME END) = 'session_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 3 THEN COLUMN_NAME END) = 'agent_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 4 THEN COLUMN_NAME END) = 'key_digest'),
                        EXISTS (SELECT 1 FROM information_schema.STATISTICS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_process_directory'
                       AND INDEX_NAME = 'view_process_directory_changes'
                     GROUP BY INDEX_NAME
                     HAVING COUNT(*) = 4 AND COUNT(SUB_PART) = 0
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 1 THEN COLUMN_NAME END) = 'product_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 2 THEN COLUMN_NAME END) = 'session_id'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 3 THEN COLUMN_NAME END) = 'rev'
                        AND MAX(CASE WHEN SEQ_IN_INDEX = 4 THEN COLUMN_NAME END) = 'start_seq')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'background_process'
                       AND COLUMN_NAME IN ('command', 'cwd') AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES')
                 AND (SELECT COUNT(*) = 2 FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_process_directory'
                       AND COLUMN_NAME IN ('command', 'cwd') AND DATA_TYPE = 'longtext' AND IS_NULLABLE = 'YES')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(backend)?;
            if !(column && creation && session_sequence && tool_state && process_directory) {
                return Err(StoreError::UnsupportedDatabase);
            }
            Ok(Some(migration::VERSION))
        })
        .await
    }

    pub(super) async fn bounded<T>(
        &self,
        operation: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        within_budget(self.budget, operation).await
    }

    pub(super) fn group_write_budget(&self) -> Duration {
        self.budget / 4
    }

    pub(super) async fn checkout(&self) -> Result<Checkout, StoreError> {
        checkout(&self.pool, self.budget).await
    }

    pub(super) fn packet_limit(&self) -> usize {
        self.packet_limit.load(Ordering::Acquire)
    }

    pub(super) async fn begin_locked(&self, session_id: &str) -> Result<Checkout, StoreError> {
        self.begin_locked_on(self.checkout().await?, session_id)
            .await
    }

    pub(super) async fn begin_existing(&self, session_id: &str) -> Result<Checkout, StoreError> {
        self.begin_existing_on(self.checkout().await?, session_id).await
    }

    /// Open a write transaction and leave the session-row fence to the caller's
    /// first statement. Commit uses this so the guard can lock the main row in
    /// the same round trip as the archive, replay and agent-head read.
    pub(super) async fn begin_write(&self) -> Result<Checkout, StoreError> {
        self.begin_write_on(self.checkout().await?).await
    }

    /// `START TRANSACTION` on a checkout that already did its autocommit probe.
    /// The caller's next statement is the session fence, same as [`Self::begin_write`].
    pub(super) async fn begin_write_on(&self, mut conn: Checkout) -> Result<Checkout, StoreError> {
        measure(
            Phase::Begin,
            (&mut *conn).execute(raw_sql("START TRANSACTION")),
        )
        .await
        .map_err(backend)?;
        #[cfg(feature = "database-contract-tests")]
        {
            conn.work = Some(span(Phase::Work));
        }
        Ok(conn)
    }

    /// The guard found no main row to lock. Drop that transaction and take the
    /// named lock the writers of a not-yet-created session use.
    pub(super) async fn lock_named_after_probe(
        &self,
        conn: Checkout,
        session_id: &str,
    ) -> Result<Checkout, StoreError> {
        let conn = conn.rollback_probe().await?;
        self.lock_checkout(conn, session_id, session_id).await
    }

    /// Use the existing main row as the session fence. On a miss, release the
    /// probe before taking the named lock used by writers of a new session.
    pub(super) async fn begin_existing_on(
        &self,
        mut conn: Checkout,
        session_id: &str,
    ) -> Result<Checkout, StoreError> {
        measure(
            Phase::Begin,
            (&mut *conn).execute(raw_sql("START TRANSACTION")),
        )
        .await
        .map_err(backend)?;
        if lock_session_row(&mut conn, session_id).await? {
            #[cfg(feature = "database-contract-tests")]
            {
                conn.work = Some(span(Phase::Work));
            }
            return Ok(conn);
        }
        let conn = conn.rollback_probe().await?;
        self.lock_checkout(conn, session_id, session_id).await
    }

    /// Promote an autocommit checkout from this provider to a locked transaction.
    /// The caller keeps the preliminary read and this promotion in one `bounded` operation.
    pub(super) async fn begin_locked_on(
        &self,
        conn: Checkout,
        session_id: &str,
    ) -> Result<Checkout, StoreError> {
        self.lock_checkout(conn, session_id, session_id).await
    }

    pub(super) async fn begin_locked_pair(
        &self,
        first: &str,
        second: &str,
    ) -> Result<Checkout, StoreError> {
        self.lock_checkout(self.checkout().await?, first, second)
            .await
    }

    /// Serialize the writers of one next-generation creation request. The session
    /// ID is not known before the transaction has located or allocated it, so the
    /// fence is the request itself rather than a session row; no session row is
    /// locked here. The locator's UNIQUE key remains the final arbiter.
    pub(super) async fn begin_creation(&self, fence: &str) -> Result<Checkout, StoreError> {
        let mut conn = self.checkout().await?;
        conn.return_mode = ReturnMode::Cleanup;
        let name = lock_name("creation", &self.database, fence);
        take_lock(&mut conn, &name, self.lock_seconds).await?;
        conn.has_named_locks = true;
        measure(
            Phase::Begin,
            (&mut *conn).execute(raw_sql("START TRANSACTION")),
        )
        .await
        .map_err(backend)?;
        #[cfg(feature = "database-contract-tests")]
        {
            conn.work = Some(span(Phase::Work));
        }
        Ok(conn)
    }

    /// An intake follows Stop's named-lock ordering. Never wait while
    /// holding another session's lock. The ordinary intake handles contention.
    pub(super) async fn begin_intake_group(
        &self, mut conn: Checkout, sessions: &[&str],
    ) -> Result<Checkout, StoreError> {
        if sessions.is_empty() || sessions.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(StoreError::RequestConflict);
        }
        // The driver has set discard-on-drop. A partial acquisition or a
        // timeout thus closes the socket, releasing every named lock.
        for session in sessions {
            let name = lock_name("session", &self.database, session);
            take_lock(&mut conn, &name, 0).await?;
        }
        conn.has_named_locks = true;
        let mut conn = self.begin_write_on(conn).await?;
        let locked: Vec<i64> = query_scalar(
            "SELECT CAST(scope.ordinal AS SIGNED) FROM JSON_TABLE(?, '$[*]' COLUMNS (
                ordinal FOR ORDINALITY,
                session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$' ERROR ON ERROR
             )) AS scope STRAIGHT_JOIN view_agent m FORCE INDEX (view_agent_session_fence)
             ON m.main_session_id = scope.session_id ORDER BY scope.ordinal FOR UPDATE OF m NOWAIT"
        ).bind(serde_json::to_string(sessions).map_err(StoreError::backend)?)
            .fetch_all(&mut *conn).await.map_err(backend)?;
        if locked.into_iter().ne(1..=sessions.len() as i64) { return Err(StoreError::RequestConflict); }
        Ok(conn)
    }

    async fn lock_checkout(
        &self,
        mut conn: Checkout,
        first: &str,
        second: &str,
    ) -> Result<Checkout, StoreError> {
        conn.return_mode = ReturnMode::Cleanup;
        // Opposite-direction forks must acquire both kinds of lock in the same order.
        let (first, second) = if first <= second {
            (first, second)
        } else {
            (second, first)
        };
        let sessions = [Some(first), (first != second).then_some(second)];
        // The named locks also serialize sessions with no main agent row yet.
        for session_id in sessions.into_iter().flatten() {
            let name = lock_name("session", &self.database, session_id);
            take_lock(&mut conn, &name, self.lock_seconds).await?;
        }
        conn.has_named_locks = true;
        measure(
            Phase::Begin,
            (&mut *conn).execute(raw_sql("START TRANSACTION")),
        )
        .await
        .map_err(backend)?;
        // Take the actual InnoDB session rows before reading scope or sampling time.
        for session_id in sessions.into_iter().flatten() {
            lock_session_row(&mut conn, session_id).await?;
        }
        #[cfg(feature = "database-contract-tests")]
        {
            // This span covers the caller's write work after the session locks.
            conn.work = Some(span(Phase::Work));
        }
        Ok(conn)
    }
}

async fn lock_session_row(conn: &mut Checkout, session_id: &str) -> Result<bool, StoreError> {
    measure(
        Phase::Lock,
        query_scalar::<MySql, i64>(
            "SELECT CAST(1 AS SIGNED) FROM view_agent FORCE INDEX (view_agent_session_fence)
             WHERE main_session_id = ? FOR UPDATE",
        )
        .bind(session_id)
        .fetch_optional(&mut **conn),
    )
    .await
    .map(|row| row.is_some())
    .map_err(backend)
}

fn invalid_dsn() -> StoreError {
    // A URL or an option value may carry credentials. Keep parse details private.
    StoreError::backend(io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid MySQL connection URL",
    ))
}

fn message_bus_namespace(options: &MySqlConnectOptions, database: &str) -> String {
    if let Some(socket) = options.get_socket() {
        let absolute = std::path::absolute(socket).ok();
        let socket = absolute.as_deref().unwrap_or(socket);
        let path = socket.as_os_str().as_encoded_bytes();
        serde_json::json!(["mysql", "socket", path, database]).to_string()
    } else {
        let host = options.get_host().trim_matches(['[', ']']);
        let host = host
            .parse::<IpAddr>()
            .map_or_else(|_| host.to_ascii_lowercase(), |address| address.to_string());
        serde_json::json!(["mysql", "tcp", host, options.get_port(), database]).to_string()
    }
}

pub(super) async fn require_unarchived(
    conn: &mut MySqlConnection,
    session_id: &str,
) -> Result<(), StoreError> {
    let archived: bool =
        query_scalar("SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?)")
            .bind(session_id)
            .fetch_one(conn)
            .await
            .map_err(backend)?;
    if archived {
        return Err(StoreError::SessionArchived);
    }
    Ok(())
}

async fn within_budget<T>(
    budget: Duration,
    operation: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    timeout(budget, operation)
        .await
        .map_err(StoreError::backend)?
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReturnMode {
    Cleanup,
    ReleaseLocks,
    Clean,
    Discard,
}

tokio::task_local! {
    // The acknowledged state applies only while this checkout is returned.
    static CHECKOUT_RETURN_MODE: ReturnMode;
}

/// Returning the connection keeps its pool permit through cleanup and ping.
pub(super) struct Checkout {
    conn: Option<PoolConnection<MySql>>,
    runtime: Handle,
    budget: Duration,
    return_mode: ReturnMode,
    has_named_locks: bool,
    #[cfg(feature = "database-contract-tests")]
    hold: Option<Span>,
    #[cfg(feature = "database-contract-tests")]
    work: Option<Span>,
}

async fn checkout(pool: &Pool<MySql>, budget: Duration) -> Result<Checkout, StoreError> {
    let conn = measure(Phase::Checkout, pool.acquire())
        .await
        .map_err(backend)?;
    #[cfg(feature = "database-contract-tests")]
    let hold = Some(span(Phase::Hold));
    Ok(Checkout {
        conn: Some(conn),
        runtime: Handle::current(),
        budget,
        return_mode: ReturnMode::Cleanup,
        has_named_locks: false,
        #[cfg(feature = "database-contract-tests")]
        hold,
        #[cfg(feature = "database-contract-tests")]
        work: None,
    })
}

impl Deref for Checkout {
    type Target = MySqlConnection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_deref().expect("live MySQL checkout")
    }
}

impl DerefMut for Checkout {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn.as_deref_mut().expect("live MySQL checkout")
    }
}

impl Checkout {
    pub(super) fn discard_on_drop(&mut self) {
        self.return_mode = ReturnMode::Discard;
    }

    /// Only for a successful, side-effect-free SELECT on a fresh autocommit checkout.
    pub(super) async fn finish_autocommit_read(mut self) -> Result<(), StoreError> {
        self.return_mode = ReturnMode::Discard;
        // SQLx MySQL's fetch_optional/fetch_one can return before the result EOF.
        // flush drains the pending response without sending another command.
        self.flush().await.map_err(backend)?;
        self.return_mode = ReturnMode::Clean;
        Ok(())
    }

    pub(super) async fn rollback_group(self) -> Result<(), StoreError> {
        let mut conn = self.rollback_probe().await?;
        if conn.has_named_locks {
            conn.return_mode = ReturnMode::ReleaseLocks;
            return Ok(());
        }
        conn.finish_autocommit_read().await
    }

    pub(super) async fn rollback_probe(mut self) -> Result<Self, StoreError> {
        // The probe transaction must be acknowledged before this checkout can
        // enter the named-lock path. An interrupted rollback cannot be reused.
        self.return_mode = ReturnMode::Discard;
        self.execute(raw_sql("ROLLBACK AND NO CHAIN NO RELEASE"))
            .await
            .map_err(backend)?;
        self.return_mode = ReturnMode::Cleanup;
        Ok(self)
    }

    pub(super) async fn begin_read_snapshot(mut self) -> Result<ReadSnapshot, StoreError> {
        // Keep the checkout disposable until COMMIT is acknowledged. An interrupted
        // start can leave a transaction override pending, and a cancelled cold SELECT
        // can leave PREPARE metadata that SQLx cannot drain as a query result.
        self.return_mode = ReturnMode::Discard;
        measure(
            Phase::Begin,
            self.execute(raw_sql(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
                 START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
            )),
        )
        .await
        .map_err(backend)?;
        Ok(ReadSnapshot(self))
    }

    async fn acknowledge_commit(&mut self) -> Result<(), StoreError> {
        #[cfg(feature = "database-contract-tests")]
        drop(self.work.take());
        self.return_mode = ReturnMode::Discard;
        // execute drains earlier replies, then consumes the full COMMIT response.
        measure(
            Phase::Commit,
            self.execute(raw_sql("COMMIT AND NO CHAIN NO RELEASE")),
        )
        .await
        .map_err(backend)?;
        Ok(())
    }

    pub(super) async fn commit(mut self) -> Result<(), StoreError> {
        self.acknowledge_commit().await?;
        // Acknowledged COMMIT ended the transaction. Only the legacy path has
        // user-level session locks that still need release.
        self.return_mode = if self.has_named_locks {
            ReturnMode::ReleaseLocks
        } else {
            ReturnMode::Clean
        };
        Ok(())
    }
}

/// A snapshot started by `begin_read_snapshot` on a fresh checkout. Its callers
/// use side-effect-free SELECTs only: READ ONLY does not prohibit session state
/// changes or user-level locks. Only an acknowledged COMMIT can return it to the pool.
pub(super) struct ReadSnapshot(Checkout);

impl Deref for ReadSnapshot {
    type Target = MySqlConnection;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for ReadSnapshot {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl ReadSnapshot {
    pub(super) async fn commit(mut self) -> Result<(), StoreError> {
        self.0.acknowledge_commit().await?;
        self.0.return_mode = ReturnMode::Clean;
        Ok(())
    }
}

#[derive(Clone, Copy, Default)]
pub(super) enum WriteStage {
    #[default]
    BeforeCommit,
    CommitIssued,
}

impl WriteStage {
    pub(super) async fn commit(
        &mut self,
        conn: Checkout,
        has_writes: bool,
    ) -> Result<(), StoreError> {
        if has_writes {
            *self = Self::CommitIssued;
        }
        conn.commit().await
    }

    pub(super) fn classify<T>(self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        result.map_err(|error| {
            let StoreError::Backend(source) = error else {
                return error;
            };
            let number = source
                .downcast_ref::<MysqlServerError>()
                .and_then(|error| error.number);
            let deadline_elapsed = source.is::<tokio::time::error::Elapsed>();
            let driver_error = source.downcast_ref::<SqlxError>();
            match self {
                Self::BeforeCommit
                    if matches!(number, Some(1205 | 1213 | 3058 | 3572))
                        || source.is::<NamedLockTimeout>()
                        || deadline_elapsed
                        || matches!(driver_error, Some(SqlxError::PoolTimedOut)) =>
                {
                    // Contention or the operation deadline prevented reaching COMMIT.
                    StoreError::Retryable(source)
                }
                Self::CommitIssued
                    if matches!(number, Some(1053 | 1158..=1161))
                        || deadline_elapsed
                        || matches!(driver_error, Some(SqlxError::Io(_))) =>
                {
                    StoreError::CommitUnknown(source)
                }
                _ => StoreError::Backend(source),
            }
        })
    }
}

impl Drop for Checkout {
    fn drop(&mut self) {
        #[cfg(feature = "database-contract-tests")]
        drop(self.work.take());
        let mut conn = self.conn.take().expect("live MySQL checkout");
        // SQLx synchronously moves the socket and permit into this future.
        let returning = conn.return_to_pool();
        // End the hold at handoff, before the return task can run cleanup or ping.
        #[cfg(feature = "database-contract-tests")]
        drop(self.hold.take());
        if self.return_mode == ReturnMode::Discard || std::thread::panicking() {
            // Drop the socket and permit before scheduling minimum-size maintenance.
            drop(returning);
        } else {
            let budget = self.budget;
            let mode = self.return_mode;
            self.runtime.spawn(async move {
                // On timeout/shutdown the future drops its socket and permit.
                let _ = timeout(budget, CHECKOUT_RETURN_MODE.scope(mode, returning)).await;
            });
        }
        // Even an empty PoolConnection needs a runtime to maintain min_connections.
        let _entered = self.runtime.enter();
        drop(conn);
    }
}

async fn after_release(conn: &mut MySqlConnection) -> Result<bool, SqlxError> {
    let mode = CHECKOUT_RETURN_MODE.try_with(|mode| *mode).unwrap_or(ReturnMode::Cleanup);
    let sql = match mode {
        ReturnMode::Clean => return Ok(true),
        ReturnMode::Discard => return Ok(false),
        ReturnMode::ReleaseLocks => "SELECT CAST(RELEASE_ALL_LOCKS() AS SIGNED) AS released",
        // A cancelled or failed write may still have a transaction and named locks.
        ReturnMode::Cleanup => "ROLLBACK AND NO CHAIN NO RELEASE; SELECT CAST(RELEASE_ALL_LOCKS() AS SIGNED) AS released",
    };
    let result = conn.fetch_all(raw_sql(sql)).await;
    if let Ok(rows) = result
        && let [row] = rows.as_slice()
        && row
            .try_get::<i64, _>("released")
            .is_ok_and(|count| count >= 0)
    {
        return Ok(true);
    }
    // An Err instructs SQLx to close the socket without another SQL command.
    Err(SqlxError::Protocol(
        "MySQL connection cleanup failed".into(),
    ))
}

#[cfg(feature = "database-contract-tests")]
const TEST_SCHEMA_LOCK: &str = "anywhere-engine-test-schema-init";

/// Holds one server-wide lock for the duration of a contract-test schema build.
/// A negative `GET_LOCK` timeout waits until the previous builder disconnects.
/// Disconnect releases the lock, including when the client budget drops this task.
#[cfg(feature = "database-contract-tests")]
struct TestSchemaGate {
    // Held until schema init returns. Dropping the socket releases GET_LOCK.
    _conn: MySqlConnection,
}

#[cfg(feature = "database-contract-tests")]
impl TestSchemaGate {
    async fn acquire(pool: &Pool<MySql>) -> Result<Self, StoreError> {
        let options = pool.connect_options().as_ref().clone();
        let mut conn = MySqlConnection::connect_with(&options)
            .await
            .map_err(backend)?;
        let granted: Option<i64> = query_scalar("SELECT CAST(GET_LOCK(?, -1) AS SIGNED)")
            .bind(TEST_SCHEMA_LOCK)
            .fetch_one(&mut conn)
            .await
            .map_err(backend)?;
        if granted != Some(1) {
            return Err(StoreError::backend(io::Error::other(
                "MySQL test schema lock was not granted",
            )));
        }
        Ok(Self { _conn: conn })
    }
}

async fn take_lock(
    conn: &mut MySqlConnection,
    name: &str,
    wait_seconds: i64,
) -> Result<(), StoreError> {
    let granted: Option<i64> = measure(
        Phase::Lock,
        query_scalar("SELECT CAST(GET_LOCK(?, ?) AS SIGNED)")
            .bind(name)
            .bind(wait_seconds)
            .fetch_one(conn),
    )
    .await
    .map_err(backend)?;
    match granted {
        Some(1) => Ok(()),
        Some(0) => Err(StoreError::backend(NamedLockTimeout)),
        _ => Err(StoreError::backend(io::Error::other(
            "MySQL named lock was not granted",
        ))),
    }
}

fn lock_name(kind: &str, database: &str, session: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"anywhere-engine.mysql\0");
    for field in [kind, database, session] {
        hasher.update((field.len() as u64).to_be_bytes());
        hasher.update(field.as_bytes());
    }
    // GET_LOCK accepts at most 64 characters. Lowercase hex uses exactly 64.
    format!("{:x}", hasher.finalize())
}

#[derive(Debug)]
struct NamedLockTimeout;

impl fmt::Display for NamedLockTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MySQL named lock timed out")
    }
}

impl std::error::Error for NamedLockTimeout {}

#[derive(Debug)]
struct MysqlServerError {
    number: Option<u16>,
    sqlstate: Option<String>,
}

impl fmt::Display for MysqlServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.sqlstate.as_deref().unwrap_or("unknown");
        match self.number {
            Some(number) => write!(f, "MySQL error {number} (SQLSTATE {state})"),
            None => write!(f, "MySQL SQLSTATE {state}"),
        }
    }
}

impl std::error::Error for MysqlServerError {}

pub(super) fn backend(error: SqlxError) -> StoreError {
    // Preserve the numeric error for transaction classification without keeping
    // the server text, which can contain keys or input excerpts.
    if let SqlxError::Database(database) = &error {
        return StoreError::backend(MysqlServerError {
            number: database
                .try_downcast_ref::<MySqlDatabaseError>()
                .map(MySqlDatabaseError::number),
            sqlstate: database
                .code()
                .filter(|state| {
                    state.len() == 5
                        && state
                            .bytes()
                            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
                })
                .map(|state| state.into_owned()),
        });
    }
    StoreError::backend(error)
}

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "database_return_tests.rs"]
mod return_tests;

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use tokio::{io::AsyncReadExt, net::TcpListener};

    use super::*;

    #[test]
    fn message_bus_namespace_uses_only_the_selected_endpoint_and_effective_database() {
        let first = MySqlConnectOptions::new()
            .host("[0:0:0:0:0:0:0:1]")
            .port(3306)
            .database("RequestedName");
        let alias = first
            .clone()
            .host("::1")
            .username("different")
            .password("fixture");
        let namespace = message_bus_namespace(&first, "effective");
        assert_eq!(namespace, message_bus_namespace(&alias, "effective"));
        assert_eq!(namespace, r#"["mysql","tcp","::1",3306,"effective"]"#);
        assert_ne!(namespace, message_bus_namespace(&first, "different"));
        assert_ne!(
            namespace,
            message_bus_namespace(&first.clone().port(3307), "effective")
        );
        let socket = first.clone().socket("/tmp/mysql-fixture.sock");
        let same_socket = alias.clone().port(3307).socket("/tmp/mysql-fixture.sock");
        let different_socket = alias.socket("/tmp/mysql-peer.sock");
        assert_eq!(
            message_bus_namespace(&socket, "effective"),
            message_bus_namespace(&same_socket, "effective")
        );
        assert_ne!(
            message_bus_namespace(&socket, "effective"),
            message_bus_namespace(&different_socket, "effective")
        );
    }

    #[test]
    fn commit_classification_depends_on_when_the_reply_was_lost() {
        let lost_reply = || {
            backend(SqlxError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "fixture socket closed",
            )))
        };
        let before: Result<(), _> = WriteStage::BeforeCommit.classify(Err(lost_reply()));
        assert!(matches!(before, Err(StoreError::Backend(_))));
        let after: Result<(), _> = WriteStage::CommitIssued.classify(Err(lost_reply()));
        assert!(matches!(after, Err(StoreError::CommitUnknown(_))));
        let rejected: Result<(), _> =
            WriteStage::CommitIssued.classify(Err(StoreError::backend(MysqlServerError {
                number: Some(1644),
                sqlstate: Some("45000".into()),
            })));
        assert!(matches!(rejected, Err(StoreError::Backend(_))));
    }

    #[tokio::test]
    async fn probe_bounds_a_stalled_handshake_and_shares_one_slot_across_clones() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let options = MySqlConnectOptions::new()
            .host("127.0.0.1")
            .port(listener.local_addr().unwrap().port())
            .database("fixture");
        let provider = MysqlProvider {
            pool: PoolOptions::new()
                .max_connections(1)
                .connect_lazy_with(options),
            probe_slot: Arc::new(Semaphore::new(1)),
            deliveries: Arc::new(super::super::run::DeliveryQueue::new(1)),
            starts: Arc::new(super::super::run::StartQueue::new(1)),
            closes: Arc::new(super::super::commit::CloseQueue::new(1)),
            watermark_batcher: Arc::new(ReadBatcher::for_observers(1)),
            step_batcher: Arc::default(),
            lease_batcher: Arc::default(),
            directory_batcher: Arc::default(),
            parent_batcher: Arc::default(),
            publication_batcher: Arc::default(),
            resume_batcher: Arc::default(),
            provenance_batcher: Arc::default(),
            packet_limit: Arc::new(AtomicUsize::new(usize::MAX)),
            database: "fixture".into(),
            budget: Duration::from_secs(10),
            lock_seconds: 10,
            masks: crate::store::step_mask::MaskState::new(),
        };
        provider.pool.close().await;
        let clone = provider.clone();
        let attempt = tokio::spawn(async move { clone.probe().await });
        let (mut socket, _) = timeout(PROBE_BUDGET, listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !timeout(Duration::from_secs(1), provider.probe())
                .await
                .unwrap()
        );
        assert!(
            !timeout(PROBE_BUDGET + Duration::from_secs(1), attempt)
                .await
                .unwrap()
                .unwrap()
        );
        // Closing the in-flight connection precedes release of the shared slot.
        assert_eq!(
            timeout(Duration::from_secs(1), socket.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}

async fn backfill_metrics(conn: &mut sqlx_mysql::MySqlConnection, update_card: &str) -> Result<(), StoreError> {
    use sqlx_core::{query::query, query_as::query_as};
    let agents = query_as::<_, (String, String, String)>(
        "SELECT product_id COLLATE utf8mb4_0900_ai_ci, session_id COLLATE utf8mb4_0900_ai_ci,
                agent_id COLLATE utf8mb4_0900_ai_ci FROM view_agent",
    ).fetch_all(&mut *conn).await.map_err(StoreError::backend)?;
    for (product, session, agent) in agents {
        let mut history_metrics = crate::store::model_metrics::MetricHistory::default();
        let mut seq = 0_i64;
        loop {
            let calls = query_as::<_, (i64, String, String)>(
                "SELECT seq, run_id COLLATE utf8mb4_0900_ai_ci, content FROM journal
                 WHERE product_id=? AND session_id=? AND agent_id=? AND seq > ?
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
        query("UPDATE view_agent SET model_metrics=? WHERE product_id=? AND session_id=? AND agent_id=?")
            .bind(history_metrics.metrics.encode()?).bind(product).bind(session).bind(agent)
            .execute(&mut *conn).await.map_err(StoreError::backend)?;
    }
    Ok(())
}
