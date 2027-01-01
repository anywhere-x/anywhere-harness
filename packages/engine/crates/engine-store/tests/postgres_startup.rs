#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

// @proves DB-03
//
// Startup layout identity. `CREATE TABLE IF NOT EXISTS` never alters an
// existing table, so a database written under the previous `inbox` layout
// would otherwise start "successfully" and fail only at the first
// next-generation write. The structure is the identity: initialization
// names the column and the index the code relies on and refuses to start on
// anything else. The product authorization lock is checked in the same
// spirit: the admission verdict is bound to the committed state of the
// product row, and the row stays locked until the admission has committed.

use std::{env, io, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        MessageAdmission, PreparedUserMessage, ProductSource, ScheduledAdmissionStore, StoreError,
    },
};
use serde_json::{Map, Value};
use sqlx_core::{connection::Connection, executor::Executor, query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-startup",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";

/// A fresh schema on the isolated server, handed to the test together with a
/// raw connection to it. Nothing is initialized: the test decides what layout
/// to build before it asks the provider to start.
async fn isolated<F>(test: impl FnOnce(PgConnectOptions, PgConnection) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    let schema = format!("startup_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let run = tokio::spawn(async move {
        let raw = PgConnection::connect_with(&scoped).await.unwrap();
        test(scoped, raw).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    run.unwrap();
}

async fn provider(options: &PgConnectOptions) -> PostgresProvider {
    PostgresProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
        .await
        .unwrap()
}

/// A product row and one idle session, written directly so the fixture does
/// not depend on the admission path under test.
async fn seed(raw: &mut PgConnection) -> String {
    query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', 'fixture')")
        .bind(PRODUCT.product_id)
        .execute(&mut *raw)
        .await
        .unwrap();
    query(
        "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at, format_version, content, content_digest, product_id)
         VALUES ('s-startup', $1, 1, 'session.created', 'create-startup', 0, 1, '{}', 'fixture', $2)",
    )
    .bind(AGENT)
    .bind(PRODUCT.product_id)
    .execute(&mut *raw)
    .await
    .unwrap();
    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('s-startup', $1, $2, 'created', 'idle', 1, 1, 1, 0)",
    )
    .bind(AGENT)
    .bind(PRODUCT.product_id)
    .execute(&mut *raw)
    .await
    .unwrap();
    "s-startup".to_owned()
}

async fn has_column(raw: &mut PgConnection) -> bool {
    query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
         WHERE pg_attribute.attrelid = 'inbox'::regclass AND pg_attribute.attname = 'input_format')",
    )
    .fetch_one(raw)
    .await
    .unwrap()
}

fn pending<'a>(session_id: &'a str, request_id: &'a str, config: &'a Map<String, Value>) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id,
        agent_id: AGENT,
        request_id,
        body: request_id,
        title: None,
        config,
        metadata: None,
    }
}

#[tokio::test]
async fn postgres_startup_accepts_an_empty_database_and_builds_the_current_layout() {
    isolated(|options, mut raw| async move {
        provider(&options).await.initialize_schema().await.unwrap();
        assert!(has_column(&mut raw).await);
        // The public answer is a locator, never a stored copy of the text.
        let answer_locator: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                 WHERE attrelid = 'view_agent'::regclass AND attname = 'answer_seq'
                   AND NOT attisdropped AND NOT attnotnull AND atttypid = 'pg_catalog.int8'::regtype)
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                 WHERE attrelid = 'view_agent'::regclass AND attname = 'subagent_result_public'
                   AND NOT attisdropped)
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                 WHERE attrelid = 'view_context'::regclass AND attname = 'public_output'
                   AND NOT attisdropped)",
        )
        .fetch_one(&mut raw)
        .await
        .unwrap();
        assert!(answer_locator);
        // A second initializer on the same database is idempotent and still passes.
        provider(&options).await.initialize_schema().await.unwrap();
    })
    .await;
}

/// The engine digests the exact UTF-8 bytes of a request number, and the schema's
/// generated column (`inbox.request_digest`) must reproduce them server-side. That
/// only holds when the database's own encoding is UTF8: on another encoding the
/// `text::bytea` cast yields that encoding's bytes, so the digest would silently
/// disagree with what the engine computed. The encoding belongs to the database,
/// not to a schema or a session, so it is checked once at initialization and a
/// non-UTF8 database is refused before any DDL runs.
#[tokio::test]
async fn postgres_startup_refuses_a_database_whose_server_encoding_is_not_utf8() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    // `template0` is the only template that may be copied into another encoding.
    let database = format!("startup_latin1_{random}");
    query(&format!(
        "CREATE DATABASE {database} ENCODING 'LATIN1' TEMPLATE template0 LC_COLLATE 'C' LC_CTYPE 'C'"
    ))
    .execute(&mut admin)
    .await
    .unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        // The precondition the case rests on: this really is a non-UTF8 database.
        let mut raw = PgConnection::connect_with(&scoped).await.unwrap();
        let encoding: String =
            query_scalar("SELECT pg_catalog.pg_encoding_to_char(pg_catalog.pg_database.encoding)
                          FROM pg_catalog.pg_database
                          WHERE datname = pg_catalog.current_database()")
            .fetch_one(&mut raw)
            .await
            .unwrap();
        assert_eq!(encoding, "LATIN1", "the fixture must be a non-UTF8 database");

        let store = provider(&scoped).await;
        let error = store.initialize_schema().await.unwrap_err();
        let refused = matches!(&error, StoreError::Backend(cause)
            if cause.downcast_ref::<io::Error>().is_some_and(|inner|
                inner.kind() == io::ErrorKind::Unsupported
                && inner.to_string().contains("server_encoding UTF8")));
        assert!(refused, "a non-UTF8 database is refused naming the UTF8 requirement: {error:?}");
        // The refusal ran before any DDL: nothing of the engine layout was created.
        let created: bool = query_scalar(
            "SELECT pg_catalog.to_regclass('journal') IS NOT NULL OR pg_catalog.to_regclass('products') IS NOT NULL",
        )
        .fetch_one(&mut raw)
        .await
        .unwrap();
        assert!(!created, "a refused start must not build any engine table");
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

/// Restarting a node must not wait on live write traffic. `CREATE INDEX IF NOT
/// EXISTS` takes the table's `ShareUpdateExclusive` lock, which a writing
/// transaction on that table blocks; a node that re-ran the whole schema file at
/// every start therefore parked behind any in-flight write, and held up the
/// write after it. Once every object exists, initialization now reads the
/// catalog and skips the DDL. The identity checks still run, so a drifted index
/// is still refused (see the other startup cases).
#[tokio::test]
async fn postgres_startup_with_every_index_present_does_not_wait_on_a_writing_transaction() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        store.initialize_schema().await.unwrap();
        let session = seed(&mut raw).await;

        // Another connection holds a writing transaction on `journal` open.
        let mut writer = PgConnection::connect_with(&options).await.unwrap();
        writer.execute("BEGIN").await.unwrap();
        query("INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at, format_version, content, content_digest, product_id)
               VALUES ('s-startup', $1, 2, 'input.received', 'held-write', 0, 1, '{}', 'fixture', $2)")
            .bind(AGENT)
            .bind(PRODUCT.product_id)
            .execute(&mut writer)
            .await
            .unwrap();

        // Control: the lock the DDL would take really is blocked by that writer.
        // A plain `CREATE INDEX IF NOT EXISTS` on the same table must not get
        // through while the transaction is open.
        let mut ddl = PgConnection::connect_with(&options).await.unwrap();
        ddl.execute("SET lock_timeout = '250ms'").await.unwrap();
        let blocked = ddl
            .execute("CREATE INDEX IF NOT EXISTS journal_session_sequence ON journal (product_id, session_id, seq)")
            .await;
        let refused = blocked.as_ref().err().and_then(|error| error.as_database_error()).is_some_and(|error| {
            error.code().is_some_and(|code| code == "55P03")
        });
        assert!(refused, "the control DDL must be blocked by the open write: {blocked:?}");
        assert_eq!(session, "s-startup");

        // The initializer must finish without waiting for that writer. Its
        // operation budget is the bound: if the DDL still ran it would wait on
        // the lock, hit the deadline and fail here.
        let started = std::time::Instant::now();
        store.initialize_schema().await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "initialization must not wait for the writing transaction, took {elapsed:?}"
        );
        // The writer is unaffected and still holds its transaction.
        writer.execute("COMMIT").await.unwrap();
        let rows: i64 = query_scalar("SELECT count(*) FROM journal WHERE source_key = 'held-write'")
            .fetch_one(&mut raw)
            .await
            .unwrap();
        assert_eq!(rows, 1, "the held write committed intact");
        // And the layout is still verified on the skipped path: an index that
        // exists but is wrong is still refused.
        raw.execute("DROP INDEX journal_session_sequence").await.unwrap();
        raw.execute("CREATE UNIQUE INDEX journal_session_sequence ON journal (session_id, agent_id, seq)")
            .await
            .unwrap();
        assert!(matches!(
            store.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
    })
    .await;
}

#[tokio::test]
async fn postgres_startup_refuses_a_database_without_the_session_allocation_position() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        store.initialize_schema().await.unwrap();
        raw.execute("DROP INDEX journal_session_sequence").await.unwrap();
        raw.execute("ALTER TABLE view_agent DROP COLUMN journal_head").await.unwrap();
        let error = store.initialize_schema().await.unwrap_err();
        assert!(matches!(error, StoreError::UnsupportedDatabase), "got {error:?}");
        let index_created: bool = query_scalar(
            "SELECT pg_catalog.to_regclass('journal_session_sequence') IS NOT NULL",
        )
        .fetch_one(&mut raw)
        .await
        .unwrap();
        assert!(!index_created, "refusal rolls back the new index");
    }).await;
}

#[tokio::test]
async fn postgres_startup_refuses_a_database_without_the_process_directory() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        store.initialize_schema().await.unwrap();
        raw.execute("DROP TABLE view_process_directory").await.unwrap();
        assert!(matches!(
            store.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        let directory_exists: bool = query_scalar(
            "SELECT pg_catalog.to_regclass('view_process_directory') IS NOT NULL",
        )
        .fetch_one(&mut raw)
        .await
        .unwrap();
        assert!(!directory_exists);
    }).await;
}

#[tokio::test]
async fn postgres_startup_refuses_a_database_without_the_process_directory_revision() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        store.initialize_schema().await.unwrap();
        raw.execute("ALTER TABLE view_agent DROP COLUMN process_directory_rev").await.unwrap();
        assert!(matches!(
            store.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
    }).await;
}

#[tokio::test]
async fn postgres_startup_refuses_a_database_without_config_sources() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        store.initialize_schema().await.unwrap();
        raw.execute("ALTER TABLE view_agent DROP COLUMN IF EXISTS config_sources")
            .await
            .unwrap();

        let error = store.initialize_schema().await.unwrap_err();
        assert!(matches!(error, StoreError::UnsupportedDatabase), "got {error:?}");
    }).await;
}

#[tokio::test]
async fn postgres_startup_refuses_a_database_without_the_locator_or_with_a_public_copy() {
    // (what the fixture changes, the column it names, whether that column is
    // present in the refused layout). The previous layout kept a public copy
    // of the answer and of every model message.
    for (statement, table, column, present_before) in [
        ("ALTER TABLE view_agent DROP COLUMN answer_seq", "view_agent", "answer_seq", false),
        ("ALTER TABLE view_agent ADD COLUMN subagent_result_public BYTEA", "view_agent", "subagent_result_public", true),
        ("ALTER TABLE view_context ADD COLUMN public_output TEXT", "view_context", "public_output", true),
    ] {
        isolated(move |options, mut raw| async move {
            let store = provider(&options).await;
            store.initialize_schema().await.unwrap();
            raw.execute(statement).await.unwrap();

            let error = store.initialize_schema().await.unwrap_err();
            assert!(matches!(error, StoreError::UnsupportedDatabase), "{statement}: got {error:?}");
            // A refused start neither repairs a missing column nor drops a
            // retired one: the column is exactly as the fixture left it.
            let present: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                 WHERE attrelid = pg_catalog.to_regclass($1) AND attname = $2 AND NOT attisdropped)",
            )
            .bind(table)
            .bind(column)
            .fetch_one(&mut raw)
            .await
            .unwrap();
            assert_eq!(present, present_before, "{statement}: the layout was rewritten");
        })
        .await;
    }
}

#[tokio::test]
async fn postgres_startup_refuses_an_index_that_allows_two_subjects_to_occupy_one_position() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        store.initialize_schema().await.unwrap();
        raw.execute("DROP INDEX journal_session_sequence").await.unwrap();
        raw.execute("CREATE UNIQUE INDEX journal_session_sequence ON journal (session_id, agent_id, seq)")
            .await
            .unwrap();
        let error = store.initialize_schema().await.unwrap_err();
        assert!(matches!(error, StoreError::UnsupportedDatabase), "got {error:?}");
    }).await;
}

/// The previous layout: an `inbox` without the generation column.
#[tokio::test]
async fn postgres_startup_refuses_a_database_without_the_input_format_column() {
    isolated(|options, mut raw| async move {
        provider(&options).await.initialize_schema().await.unwrap();
        raw.execute("ALTER TABLE inbox DROP COLUMN input_format").await.unwrap();
        assert!(!has_column(&mut raw).await);
        // The old layout is intact otherwise; nothing in the DDL would add the
        // column back, so the only thing standing between it and a "successful"
        // start that fails later is the identity check.
        let error = provider(&options).await.initialize_schema().await.unwrap_err();
        assert!(matches!(error, StoreError::UnsupportedDatabase), "got {error:?}");
        // Still the old layout: the refusal changed nothing.
        assert!(!has_column(&mut raw).await, "a refused start must not half-upgrade the database");
    })
    .await;
}

/// Why the identity matters: on the previous layout the pending dedup lookup
/// has no column to read. A caller that ignores the refused start gets a
/// backend error naming the missing structure and never a silent legacy
/// write; the refused start itself writes nothing.
#[tokio::test]
async fn postgres_startup_refusal_leaves_the_old_layout_unwritten() {
    isolated(|options, mut raw| async move {
        provider(&options).await.initialize_schema().await.unwrap();
        let session = seed(&mut raw).await;
        raw.execute("ALTER TABLE inbox DROP COLUMN input_format").await.unwrap();
        let refused = provider(&options).await.initialize_schema().await.unwrap_err();
        assert!(matches!(refused, StoreError::UnsupportedDatabase));
        let result = provider(&options)
            .await
            .submit_pending_message(pending(&session, "after-refusal", &Map::new()))
            .await;
        let Err(StoreError::Backend(error)) = result else {
            panic!("expected a backend error on the old layout");
        };
        let message = error.to_string();
        // 42703 is undefined_column: the write names the structure the
        // start already refused on, and nothing is written.
        assert!(
            message.contains("42703"),
            "the failure is the missing column, not a silent legacy write: {message}"
        );
        let rows: i64 = query_scalar("SELECT count(*) FROM inbox")
            .fetch_one(&mut raw)
            .await
            .unwrap();
        assert_eq!(rows, 0, "nothing was written on the old layout");
    })
    .await;
}

/// The admission verdict is bound to the committed product row. While another
/// transaction holds the product row, the admission waits instead of reading
/// a verdict that could be stale by the time it commits; once the holder
/// releases the row the admission proceeds. A committed revocation is honored
/// by the next admission.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_pending_admission_waits_for_the_product_row_and_honors_a_committed_revocation() {
    isolated(|options, mut raw| async move {
        let provider = provider(&options).await;
        provider.initialize_schema().await.unwrap();
        let session = seed(&mut raw).await;
        let config = Map::new();

        // Hold the product row in an open transaction on another connection.
        let mut holder = PgConnection::connect_with(&options).await.unwrap();
        holder.execute("BEGIN").await.unwrap();
        query("SELECT 1 FROM products WHERE id = $1 FOR UPDATE")
            .bind(PRODUCT.product_id)
            .fetch_one(&mut holder)
            .await
            .unwrap();
        let admitting = provider.clone();
        let (spawn_session, spawn_config) = (session.clone(), config.clone());
        let admission = tokio::spawn(async move {
            admitting
                .submit_pending_message(pending(&spawn_session, "during", &spawn_config))
                .await
        });
        // The admission is blocked on the row lock: observe it as a backend in
        // lock wait, a durable fact, rather than racing a yield against it.
        let mut waiting = false;
        for _ in 0..250 {
            let blocked: i64 = query_scalar(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity
                 WHERE datname = pg_catalog.current_database()
                   AND pg_catalog.pg_stat_activity.wait_event_type = 'Lock'
                   AND pg_catalog.pg_stat_activity.pid <> pg_catalog.pg_backend_pid()",
            )
            .fetch_one(&mut raw)
            .await
            .unwrap();
            if blocked > 0 {
                waiting = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(waiting, "the admission is waiting for the product row");
        assert!(!admission.is_finished());

        // Release the holder without revoking: the admission proceeds and commits.
        holder.execute("COMMIT").await.unwrap();
        let (_, during) = admission.await.unwrap().unwrap();
        assert!(matches!(during.admission, MessageAdmission::Delivered(_)));

        // A committed revocation is honored by the next admission.
        query("UPDATE products SET status = 'disabled' WHERE id = $1")
            .bind(PRODUCT.product_id)
            .execute(&mut raw)
            .await
            .unwrap();
        let revoked = provider
            .submit_pending_message(pending(&session, "after-revoke", &config))
            .await
            .unwrap_err();
        assert!(matches!(revoked, StoreError::UnverifiedProduct), "got {revoked:?}");
        let rows: i64 = query_scalar("SELECT count(*) FROM inbox")
            .fetch_one(&mut raw)
            .await
            .unwrap();
        assert_eq!(rows, 1, "only the one admitted input exists; the refused one wrote nothing");
    })
    .await;
}

/// The authorization verdict is read after the lock: an expired credential is
/// refused on the same path, before any session is read.
#[tokio::test]
async fn postgres_pending_admission_refuses_an_expired_or_revoked_product_before_any_write() {
    isolated(|options, mut raw| async move {
        let provider = provider(&options).await;
        provider.initialize_schema().await.unwrap();
        let session = seed(&mut raw).await;
        let config = Map::new();

        let mut stale = pending(&session, "stale-version", &config);
        stale.product.product_auth_version = 2;
        assert!(matches!(
            provider.submit_pending_message(stale).await.unwrap_err(),
            StoreError::UnverifiedProduct
        ));

        let mut expired = pending(&session, "expired", &config);
        expired.product.expires_at = 0.0;
        assert!(matches!(
            provider.submit_pending_message(expired).await.unwrap_err(),
            StoreError::UnverifiedProduct
        ));

        let rows: i64 = query_scalar("SELECT count(*) FROM inbox")
            .fetch_one(&mut raw)
            .await
            .unwrap();
        assert_eq!(rows, 0);
        let revision: i64 = query_scalar("SELECT rev FROM view_agent WHERE session_id = $1")
            .bind(&session)
            .fetch_one(&mut raw)
            .await
            .unwrap();
        assert_eq!(revision, 1, "a refused admission moves no revision");
    })
    .await;
}

// @proves DB-04
#[tokio::test]
async fn offline_schema_version_refuses_drift_without_repair() {
    isolated(|options, mut raw| async move {
        let store = provider(&options).await;
        assert_eq!(store.offline_database(false).await.unwrap(), None);
        store.initialize_schema().await.unwrap();
        raw.execute(include_str!("support/postgres_v1_endpoints.sql")).await.unwrap();
        raw.execute(include_str!("support/legacy_compaction_cards.sql")).await.unwrap();
        assert!(store.initialize_schema().await.is_err());
        assert_eq!(store.offline_database(false).await.unwrap(), Some(1));
        assert_eq!(store.offline_database(true).await.unwrap(), Some(7));
        use anywhere_engine_store::store::CompactionStore;
        let parent = store.read_compaction_archives(
            "registered", "archive-upgrade", "main", "run", 50,
        ).await.unwrap();
        assert!(parent.entries.is_empty());
        assert!(query_scalar::<_, bool>("SELECT to_regclass('view_timeline_compaction') IS NULL")
            .fetch_one(&mut raw).await.unwrap());
        assert!(parent.baseline_matches());
        let child = store.read_compaction_archives(
            "registered", "archive-upgrade", "child", "run", 50,
        ).await.unwrap();
        assert_eq!(child.latest_seq, 7);
        assert_eq!(child.entries[0].archive_name, "Child");
        assert!(!child.baseline_matches());

        assert_eq!(query_scalar::<_, i64>("SELECT count(*) FROM device_endpoint_bindings WHERE endpoint='dep_v1'
            AND binding_kind='product' AND product_id='registered' AND reconnect_digest IS NULL").fetch_one(&mut raw).await.unwrap(), 1);
        // BL-30: v2 -> v3 adds the nullable agent name; startup then accepts the database.
        assert_eq!(query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
            WHERE attrelid = pg_catalog.to_regclass('view_agent') AND attname = 'agent_name' AND NOT attisdropped AND NOT attnotnull)")
            .fetch_one(&mut raw).await.unwrap(), true);
        assert!(store.initialize_schema().await.is_ok());
        assert_eq!(store.offline_database(true).await.unwrap(), Some(7));
        raw.execute("UPDATE engine_schema SET version = 42").await.unwrap();
        assert!(store.initialize_schema().await.is_err());
        assert!(store.offline_database(true).await.is_err());
        assert_eq!(store.offline_database(false).await.unwrap(), Some(42));
        raw.execute("UPDATE engine_schema SET version = 7; DROP TABLE admin_audit").await.unwrap();
        assert!(store.initialize_schema().await.is_err());
        assert!(query_scalar::<_, bool>("SELECT to_regclass('admin_audit') IS NULL").fetch_one(&mut raw).await.unwrap());
    }).await;
}
