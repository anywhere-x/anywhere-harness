#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @scenario postgres-storage-column-compression@388616851d098330

use std::{env, io::Write, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{providers::postgres::PostgresProvider, store::StoreError};
use flate2::{Compression, write::GzEncoder};
use sha2::{Digest, Sha256};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

async fn isolated<F>(test: impl FnOnce(PostgresProvider, PgConnection) -> F + Send + 'static)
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
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("storage_compression_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await.options([("default_toast_compression", "pglz")]);
    let run = tokio::spawn(async move {
        let provider =
            PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
                .await
                .unwrap();
        let observer = PgConnection::connect_with(&scoped).await.unwrap();
        test(provider, observer).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    run.unwrap();
}

// @scenario storage-reclamation@d3e0572aa3fbe5ab
#[tokio::test]
async fn new_tables_declare_lz4_and_round_trip_exact_bytes() {
    isolated(|provider, mut observer| async move {
        provider.initialize_schema().await.unwrap();

        let columns: Vec<(String, String, String, String)> = query_as(
            "SELECT c.relname::text, a.attname::text,
                    pg_catalog.format_type(a.atttypid, a.atttypmod), a.attcompression::text
             FROM pg_catalog.pg_attribute a
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = pg_catalog.current_schema()
               AND a.attnum > 0 AND NOT a.attisdropped
               AND (a.attcompression <> '' OR (c.relname = 'archive_block' AND a.attname = 'payload'))
             ORDER BY c.relname::text COLLATE \"C\", a.attname::text COLLATE \"C\"",
        )
        .fetch_all(&mut observer)
        .await
        .unwrap();
        let expected = [
            ("archive_block", "payload", "bytea", ""),
            ("delivery_outbox", "content", "text", "l"),
            ("inbox", "body", "bytea", "l"),
            ("journal", "content", "text", "l"),
            ("view_agent", "blocks", "text", "l"),
            ("view_agent", "config", "text", "l"),
            ("view_agent", "inherited_subagents", "text", "l"),
            ("view_agent", "metadata", "text", "l"),
            ("view_agent", "open_tools", "text", "l"),
            ("view_agent", "source_principal", "text", "l"),
            ("view_agent", "tool_sources", "text", "l"),
            ("view_compaction_input", "content", "text", "l"),
            ("view_context", "message", "text", "l"),
            ("view_review_input", "content", "text", "l"),
            ("view_run_step", "approval_config", "text", "l"),
            ("view_run_step", "content", "text", "l"),
            ("view_subagent_detail_source", "content", "text", "l"),
            ("view_timeline", "payload", "text", "l"),
        ];
        let columns: Vec<_> = columns
            .iter()
            .map(|(table, column, data_type, compression)| {
                (table.as_str(), column.as_str(), data_type.as_str(), compression.as_str())
            })
            .collect();
        assert_eq!(columns, expected);

        observer
            .execute(
                "INSERT INTO view_agent
                    (session_id, agent_id, product_id, parent_agent_id, creation_state, status,
                     folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('session', 'agent', 'product', NULL, 'created', 'idle', 0, 0, 0, 0),
                        ('session', 'child', 'product', 'agent', 'created', 'idle', 1, 0, 0, 0)",
            )
            .await
            .unwrap();
        let body = "原文\0🧪e\u{301}\n".repeat(1024).into_bytes();
        query(
            "INSERT INTO inbox
                (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id,
                 source_principal)
             VALUES ('product', 'session', 'agent', 'source', 'user_message', ''::bytea, $1, false, '{}',
                     'request', '{}')",
        )
        .bind(&body)
        .execute(&mut observer)
        .await
        .unwrap();
        let (stored_body, compression): (Vec<u8>, Option<String>) = query_as(
            "SELECT body, pg_catalog.pg_column_compression(body)::text
             FROM inbox WHERE product_id = 'product' AND source_key = 'source'",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(compression.as_deref(), Some("lz4"));
        assert_eq!(stored_body, body);

        let detail_content = serde_json::json!({
            "message": {"content": std::str::from_utf8(&body).unwrap()}
        })
        .to_string();
        let content_digest = format!("{:x}", Sha256::digest(detail_content.as_bytes()));
        query(
            "INSERT INTO view_subagent_detail_source
                (product_id, session_id, agent_id, seq, run_id, type, step, format_version,
                 content, content_digest, occurred_at)
             VALUES ('product', 'session', 'child', 1, 'run', 'model.call', 1, 3, $1, $2, 1)",
        )
        .bind(&detail_content)
        .bind(&content_digest[..16])
        .execute(&mut observer)
        .await
        .unwrap();
        let (stored_detail, compression): (String, Option<String>) = query_as(
            "SELECT content, pg_catalog.pg_column_compression(content)::text
             FROM view_subagent_detail_source
             WHERE product_id = 'product' AND session_id = 'session' AND agent_id = 'child' AND seq = 1",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(compression.as_deref(), Some("lz4"));
        assert_eq!(stored_detail.as_bytes(), detail_content.as_bytes());

        let mut gzip = GzEncoder::new(Vec::new(), Compression::new(6));
        gzip.write_all(&body).unwrap();
        let payload = gzip.finish().unwrap();
        query(
            "INSERT INTO archive_block (product_id, session_id, agent_id, payload, packed_at)
             VALUES ('product', 'archived', 'agent', $1, 1)",
        )
        .bind(&payload)
        .execute(&mut observer)
        .await
        .unwrap();
        let stored_payload: Vec<u8> = query_scalar(
            "SELECT payload FROM archive_block WHERE product_id = 'product' AND session_id = 'archived'",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(stored_payload, payload);
    })
    .await;
}

// @scenario storage-reclamation@d3e0572aa3fbe5ab
#[tokio::test]
async fn repeated_initialization_preserves_existing_tables_and_rows() {
    isolated(|provider, mut observer| async move {
        provider.initialize_schema().await.unwrap();
        observer
            .execute("ALTER TABLE journal ALTER COLUMN content SET COMPRESSION pglz")
            .await
            .unwrap();
        let content = serde_json::json!({"body": "原有流水".repeat(1024)}).to_string();
        query(
            "INSERT INTO journal
                (product_id, session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest)
             VALUES ('product', 'session', 'agent', 1, 'session.created', 1, 1, $1, 'digest')",
        )
        .bind(&content)
        .execute(&mut observer)
        .await
        .unwrap();

        let state = "SELECT pg_catalog.pg_relation_filenode(a.attrelid)::bigint,
                            a.attcompression::text, j.content
                     FROM pg_catalog.pg_attribute a CROSS JOIN journal j
                     WHERE a.attrelid = 'journal'::regclass AND a.attname = 'content'";
        let before: (i64, String, String) = query_as(state).fetch_one(&mut observer).await.unwrap();
        assert_eq!(before.1, "p");
        assert_eq!(before.2, content);

        provider.initialize_schema().await.unwrap();
        let after: (i64, String, String) = query_as(state).fetch_one(&mut observer).await.unwrap();
        assert_eq!(after, before);
    })
    .await;
}

#[tokio::test]
async fn initialization_rejects_a_database_without_step_recovery_storage() {
    isolated(|provider, mut observer| async move {
        provider.initialize_schema().await.unwrap();
        observer.execute("DROP TABLE view_run_step").await.unwrap();
        assert!(matches!(
            provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        let still_missing: bool = query_scalar(
            "SELECT pg_catalog.to_regclass('view_run_step') IS NULL",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert!(still_missing);
    })
    .await;
}
