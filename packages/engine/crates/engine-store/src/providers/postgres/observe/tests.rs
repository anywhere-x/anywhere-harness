use std::{num::NonZeroU32, task::Poll, time::Duration};

use sqlx_core::{executor::Executor, raw_sql::raw_sql};
use tokio::time::timeout;

use super::*;
use crate::store::observe::ObservationSource;

// @proves SV-03 DI-04
#[tokio::test]
async fn postgres_established_watermarks_are_batched_and_recheck_each_scope() {
    let provider = PostgresProvider::connect_dsn(
        &std::env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required"),
        "",
        NonZeroU32::MIN,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    // This provider has one connection. Its temp tables isolate the fixture
    // and shadow only the relations used by the real point and batch queries.
    provider.read(|conn| Box::pin(async move {
        conn.execute(raw_sql(
            "CREATE TEMP TABLE products (id text PRIMARY KEY, status text, product_auth_version bigint, product_key_version bigint);
             CREATE TEMP TABLE view_agent (product_id text, session_id text, agent_id text, parent_agent_id text,
                creation_state text, rev bigint, timeline_reset_rev bigint);
             CREATE TEMP TABLE archive_block (product_id text, session_id text);
             INSERT INTO products VALUES ('a', 'enabled', 1, 2), ('b', 'enabled', 3, 4), ('off', 'disabled', 1, 2);
             INSERT INTO view_agent VALUES ('a', 'one', 'main', NULL, 'created', 9, 2),
                 ('b', 'two', 'main', NULL, 'created', 12, 5),
                 ('b', 'two', 'child', 'main', 'created', 8, 4),
                 ('b', 'two', 'foreign-child', 'different', 'created', 8, 4),
                 ('a', 'archived', 'main', NULL, 'created', 8, 3);
             INSERT INTO archive_block VALUES ('a', 'archived')",
        )).await.map_err(backend)?;
        Ok(())
    })).await.unwrap();

    let read = |product_id: &'static str, auth_version, key_version, session_id: &'static str, agent_id: &'static str| {
        provider.observation_watermark_with_reset(
            ObserveAuthorization::Established(ObservationSource { product_id, auth_version, key_version }),
            ObserveTarget { session_id, agent_id },
        )
    };
    let mut group = Box::pin(async {
        tokio::join!(
            read("a", 1, 2, "one", "main"),
            read("b", 3, 4, "two", "child"),
            read("a", 0, 2, "one", "main"),
            read("b", 3, 2, "two", "child"),
            read("a", 1, 2, "two", "main"),
            read("a", 1, 2, "archived", "main"),
            read("b", 3, 4, "two", "foreign-child"),
            read("off", 1, 2, "one", "main"),
        )
    });
    std::future::poll_fn(|cx| {
        assert!(group.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }).await;
    assert_eq!(provider.watermark_reads.pending_count(), 8);
    let (one, child, stale_auth, stale_key, foreign, archived, wrong_parent, disabled) =
        timeout(Duration::from_secs(5), group).await.unwrap();
    for (result, expected) in [(one, (9, 2)), (child, (8, 4))] {
        let watermark = result.unwrap();
        assert_eq!((watermark.revision, watermark.timeline_reset_rev), expected);
    }
    for result in [stale_auth, stale_key, disabled] {
        assert!(matches!(result, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
    }
    for result in [foreign, archived, wrong_parent] {
        assert!(matches!(result, Err(ObserveError::Store(StoreError::AgentNotFound))));
    }

    provider.read(|conn| Box::pin(async move {
        conn.execute(raw_sql("UPDATE products SET product_auth_version = 2 WHERE id = 'a';
            UPDATE view_agent SET rev = 13, timeline_reset_rev = 13 WHERE product_id = 'a' AND session_id = 'one'"))
            .await.map_err(backend)?;
        Ok(())
    })).await.unwrap();
    let (revoked, current) = tokio::join!(read("a", 1, 2, "one", "main"), read("a", 2, 2, "one", "main"));
    assert!(matches!(revoked, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
    let current = current.unwrap();
    assert_eq!((current.revision, current.timeline_reset_rev), (13, 13));
    provider.close().await.unwrap();
}

#[tokio::test]
async fn postgres_bounded_context_distinguishes_empty_from_over_budget() {
    let provider = PostgresProvider::connect_dsn(
        &std::env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required"),
        "",
        NonZeroU32::MIN,
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    // @proves SV-03
    provider.read(|conn| Box::pin(async move {
        conn.execute(raw_sql(
            r#"CREATE TEMP TABLE view_context (
                product_id text, session_id text, agent_id text, state text,
                entry_key text, message text, seq bigint NOT NULL, idx bigint
            );
            INSERT INTO view_context
                SELECT 'p', 'row-limit', 'a', 'active', seq::text, 'invalid JSON', seq, 0
                FROM generate_series(1, 4096) AS seq;
            INSERT INTO view_context VALUES
                ('p', 'empty', 'a', 'archived', 'ignored', 'invalid JSON', 1, 0),
                ('p', 'byte-limit', 'a', 'active', 'oversized', repeat('x', 8388609), 1, 0),
                ('p', 'fits', 'a', 'active', 'second', '{"role":"user","content":"second"}', 2, 0),
                ('p', 'fits', 'a', 'active', 'first', '{"role":"user","content":"first"}', 1, 0)"#,
        )).await.map_err(backend)?;

        for (session, expected) in [
            ("empty", Some(&[][..])),
            ("row-limit", None),
            ("byte-limit", None),
            ("fits", Some(&["first", "second"][..])),
        ] {
            let target = Target { product: "p".into(), session: session.into(), agent: "a".into() };
            let actual = bounded_context(conn, &target, 7).await.unwrap();
            match (actual, expected) {
                (Some(snapshot), Some(keys)) => {
                    assert_eq!(snapshot.rev, 7);
                    let actual: Vec<_> = snapshot.entries.iter().map(|entry| entry.key.as_str()).collect();
                    assert_eq!(actual, keys, "{session}");
                }
                (None, None) => (),
                _ => panic!("unexpected budget outcome for {session}"),
            }
        }
        Ok(())
    })).await.unwrap();
    provider.close().await.unwrap();
}

#[test]
fn postgres_review_chunks_reserve_statement_headers() {
    let row = || ReviewInputRow {
        session_id: "s".into(), agent_id: "a".into(), run_id: "r".into(), seq: 1,
        content: String::new(), digest: "d".repeat(64),
    };
    let mut rows = [row(), row()];
    let empty_bytes: usize = rows.iter().map(|row| row.bytes("p")).sum();
    let payload = REVIEW_BATCH_BYTES - 128 - empty_bytes;
    rows[0].content = "x".repeat(payload / 2);
    rows[1].content = "y".repeat(payload - payload / 2);
    assert_eq!(rows.iter().map(|row| row.bytes("p")).sum::<usize>(), REVIEW_BATCH_BYTES - 128);
    assert_eq!(review_batch_len("p", &rows), 1, "fixed protocol headers cannot disappear at a two-row boundary");
    rows[1].content.truncate(rows[1].content.len() - REVIEW_STATEMENT_BYTES);
    assert_eq!(review_batch_len("p", &rows), 2);
    rows[0].content = "x".repeat(REVIEW_BATCH_BYTES + 1);
    assert_eq!(review_batch_len("p", &rows), 1, "an oversized single row remains intact");
    assert_eq!(review_batch_len("p", &[]), 0);
}
