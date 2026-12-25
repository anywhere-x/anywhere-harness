#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, LeaseStore, ProductSource,
        RunIntakeStore, StoreError,
    },
};
use sqlx_core::{connection::Connection, executor::Executor, query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgConnection};

#[tokio::test]
async fn idle_open_uses_the_agent_view_and_archive_checks_creation_history() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("isolated PostgreSQL fixture required")
        .parse()
        .expect("valid fixture configuration");
    assert_eq!(options.get_host(), "127.0.0.1");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let schema = format!("cold_open_identity_{suffix}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(async move {
        let store = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        let mut fixture = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ('fixture', 'fixture', 'fixture', 'fixture')")
            .execute(&mut fixture)
            .await
            .unwrap();

        // A child's created view may stand after other subjects' positions.
        // History validation belongs to the archive path.
        let cases: &[(&str, Option<&str>, &[(i64, &str)], bool)] = &[
            ("child-after-gap", Some("main"), &[(7, "session.created")], true),
            ("late-creation", Some("main"), &[(3, "run.started"), (4, "session.created")], false),
            ("wrong-first-fact", Some("main"), &[(2, "run.ended"), (3, "session.created")], false),
            ("no-creation", Some("main"), &[(7, "run.started")], false),
            ("main-after-gap", None, &[(7, "session.created")], false),
        ];
        let product = ProductSource {
            product_id: "fixture",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        for &(session, parent, facts, expected) in cases {
            let agent = if parent.is_some() { "child" } else { "main" };
            if parent.is_some() {
                seed_subject(&mut fixture, session, "main", None, &[(1, "session.created")]).await;
            }
            seed_subject(&mut fixture, session, agent, parent, facts).await;
            if expected {
                let token = store.acquire_lease(session, agent, "worker").await.unwrap().unwrap().token;
                fixture.execute("ALTER TABLE journal RENAME TO fixture_journal").await.unwrap();
                let opened = store.open_run(session, agent, "run", &token).await;
                fixture.execute("ALTER TABLE fixture_journal RENAME TO journal").await.unwrap();
                assert!(matches!(opened, Ok(None)), "{session}: {opened:?}");
            } else {
                let archived = store.archive_current(
                    ArchiveSession {
                        target: ArchiveTarget { product, session_id: session },
                        retention_seconds: 60.0,
                        close_active: false,
                        holder: "archive",
                    },
                    "verify-creation-history",
                ).await;
                assert!(matches!(archived, Err(ArchiveError::Store(StoreError::InconsistentState))),
                    "{session}: {archived:?}");
                let marked: bool = query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM journal WHERE session_id = $1 AND type = 'session.archived')
                         OR EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1)",
                ).bind(session).fetch_one(&mut fixture).await.unwrap();
                assert!(!marked, "{session}: partial archive");
            }
        }
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

async fn seed_subject(
    fixture: &mut PgConnection,
    session: &str,
    agent: &str,
    parent: Option<&str>,
    facts: &[(i64, &str)],
) {
    let head = facts.last().unwrap().0;
    for &(seq, kind) in facts {
        query("INSERT INTO journal (product_id, session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest)
               VALUES ('fixture', $1, $2, $3, $4, 0, 1, '{}', '44136fa355b3678a')")
            .bind(session)
            .bind(agent)
            .bind(seq)
            .bind(kind)
            .execute(&mut *fixture)
            .await
            .unwrap();
    }
    query("INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state,
                                  status, folded_through, journal_head, rev, agent_rev, inbox_rev)
           VALUES ($1, $2, 'fixture', $3, 'created', 'idle', $4,
                   CASE WHEN $3::text IS NULL THEN $4 ELSE 0 END, 1, 1, 0)")
        .bind(session)
        .bind(agent)
        .bind(parent)
        .bind(head)
        .execute(&mut *fixture)
        .await
        .unwrap();
    if parent.is_some() {
        query("UPDATE view_agent SET journal_head = $2
               WHERE product_id = 'fixture' AND session_id = $1 AND parent_agent_id IS NULL")
            .bind(session)
            .bind(head)
            .execute(fixture)
            .await
            .unwrap();
    }
}
