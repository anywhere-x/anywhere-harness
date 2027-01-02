use serde_json::Value;
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_scalar::query_scalar,
    row::Row,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

use super::*;

async fn explain_fixture(connection: &mut PgConnection, execution: &str) -> Value {
    let explain = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) {execution}");
    let row = query(&explain).fetch_one(connection).await.unwrap();
    serde_json::from_str(row.try_get_unchecked::<&str, _>(0).unwrap()).unwrap()
}

fn plan_nodes(plan: &Value) -> impl Iterator<Item = &Value> {
    let mut pending = vec![plan];
    std::iter::from_fn(move || {
        let node = pending.pop()?;
        if let Some(children) = node["Plans"].as_array() {
            pending.extend(children);
        }
        Some(node)
    })
}

#[tokio::test]
async fn postgres_unleased_page_seeks_and_probes_only_current_keys() {
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let name = format!("wake_plan_{suffix}");
    let options = super::pg_statement_counts::isolate_database(&mut admin, &options, &name).await;
    let result = tokio::spawn(async move {
    let mut connection = PgConnection::connect_with(&options).await.unwrap();
    let mut fixture = connection.begin().await.unwrap();
    fixture.execute(include_str!("schema.sql")).await.unwrap();
    fixture
        .execute(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev)
             SELECT prefix || lpad(n::text, 5, '0'), 'm', 'fixture', 'created',
                    CASE WHEN prefix = 'u' AND n % 2 = 1 THEN 'idle' ELSE 'running' END,
                    1, 1, 1, 0
             FROM generate_series(1, 20000) n CROSS JOIN (VALUES ('e'), ('u')) AS p(prefix);
             INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
             SELECT product_id, session_id, agent_id, 'fixture', 'fixture', 5 FROM view_agent
             WHERE session_id < 'u' OR session_id IN ('u19001', 'u19002');
             INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config,
                                request_id, source_principal, product_id)
             SELECT session_id, agent_id, 'fixture', 'user_message', '', '', true, '{}',
                    'fixture', '{}', product_id FROM view_agent WHERE status = 'idle';
             ANALYZE view_agent; ANALYZE inbox; ANALYZE lease;",
        )
        .await
        .unwrap();
    fixture
        .execute(
            format!("PREPARE unleased_after (bigint, text, text, text) AS {UNLEASED_AFTER}")
                .as_str(),
        )
        .await
        .unwrap();
    fixture
        .execute(
            format!("PREPARE runnable_after_expired (bigint, double precision, text, text, text) \
                     AS {RUNNABLE_AFTER_EXPIRED}").as_str(),
        )
        .await
        .unwrap();
    for mode in ["force_custom_plan", "force_generic_plan"] {
        fixture
            .execute(format!("SET LOCAL plan_cache_mode = {mode}").as_str())
            .await
            .unwrap();
        let raw = explain_fixture(&mut fixture, "EXECUTE unleased_after (10, 'u19000', 'm', 'fixture')").await;
        let root = &raw[0]["Plan"];
        assert_eq!(root["Actual Rows"].as_f64(), Some(10.0), "{raw}");

        let mut candidate_ranges = 0;
        let mut lease_probes = Vec::new();
        for node in plan_nodes(root) {
            if matches!(
                node["Index Name"].as_str(),
                Some("view_agent_wake_running" | "inbox_wake_user")
            ) {
                let condition = node["Index Cond"].as_str().unwrap_or_default();
                assert!(
                    condition.contains("session_id, agent_id, product_id")
                        && condition.contains(" > "),
                    "{raw}"
                );
                candidate_ranges += 1;
            }
            if node["Relation Name"] == "lease" {
                assert_eq!(node["Index Name"], "lease_pkey", "{raw}");
                let condition = node["Index Cond"].as_str().unwrap_or_default();
                assert!(
                    condition.contains("session_id =")
                        && condition.contains("agent_id =")
                        && condition.contains("product_id ="),
                    "{raw}"
                );
                assert!(node["Actual Rows"].as_f64().unwrap() <= 1.0, "{raw}");
                lease_probes.push(node["Actual Loops"].as_f64().unwrap());
            }
        }
        assert_eq!(candidate_ranges, 2, "{raw}");
        assert_eq!(lease_probes.len(), 2, "{raw}");
        assert!(
            lease_probes
                .iter()
                .all(|count| (1.0..=12.0).contains(count)),
            "{raw}"
        );
        eprintln!(
            "{mode}: 10 results, 2 candidate index ranges, lease PK probes {lease_probes:?}"
        );
        for (after, expired_rows) in [("e19000", 10), ("e19996", 6)] {
            let raw = explain_fixture(
                &mut fixture,
                &format!("EXECUTE runnable_after_expired (10, 5, '{after}', 'm', 'fixture')"),
            ).await;
            let root = &raw[0]["Plan"];
            assert_eq!(root["Actual Rows"].as_u64(), Some(10), "{raw}");
            let expired = plan_nodes(root).find(|node| node["Index Name"] == "lease_wake_expiry")
                .unwrap_or_else(|| panic!("expired leases must drive the ordered seek: {raw}"));
            let condition = expired["Index Cond"].as_str().unwrap_or_default();
            assert!(condition.contains("expires_at <= ") && condition.contains(" > "), "{raw}");
            assert_eq!(expired["Actual Rows"].as_u64(), Some(expired_rows), "{raw}");
            let candidates = plan_nodes(root).find(|node| node["Subplan Name"] == "CTE candidates")
                .unwrap_or_else(|| panic!("missing unleased candidates: {raw}"));
            assert_eq!(candidates["Actual Rows"].as_u64(), Some(10 - expired_rows), "{raw}");
            let mut streams = 0;
            for node in plan_nodes(candidates).filter(|node| {
                matches!(node["Index Name"].as_str(), Some("view_agent_wake_running" | "inbox_wake_user"))
            }) {
                streams += 1;
                if expired_rows == 10 {
                    assert_eq!(node["Actual Loops"].as_u64(), Some(0), "{raw}");
                }
            }
            assert_eq!(streams, 2, "{raw}");
            eprintln!("{mode}: {expired_rows} ordered overdue leases, {} unleased candidates", 10 - expired_rows);
        }
    }
    fixture.rollback().await.unwrap();
    }).await;
    super::pg_statement_counts::drop_database(&mut admin, &name, true).await;
    result.unwrap();
}

#[tokio::test]
async fn postgres_wake_queries_isolate_same_numbered_products() {
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let name = format!("wake_isolation_{suffix}");
    let options = super::pg_statement_counts::isolate_database(&mut admin, &options, &name).await;
    let result = tokio::spawn(async move {
    let mut connection = PgConnection::connect_with(&options).await.unwrap();
    let mut fixture = connection.begin().await.unwrap();
    fixture.execute(include_str!("schema.sql")).await.unwrap();
    fixture
        .execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                 folded_through, rev, agent_rev, inbox_rev)
         SELECT product, 'shared', 'm', 'created', 'idle', 1, 1, 1, 0
         FROM (VALUES ('first'), ('second'), ('third'), ('fourth')) AS tenants(product);
         INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body,
                            wake, config, request_id, source_principal)
         SELECT product_id, session_id, agent_id, 'request', 'user_message', '', '', true, '{}',
                'request', '{}' FROM view_agent WHERE product_id <> 'fourth';
         INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
         VALUES ('first', 'shared', 'm', 'first-token', 'worker', 5),
                ('second', 'shared', 'm', 'second-token', 'worker', 5);
         INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
         VALUES ('first', 'shared', 'm', 1);",
        )
        .await
        .unwrap();

    assert!(matches!(
        read_wake_target(&mut fixture, "shared", "m").await,
        Err(StoreError::InvalidIdentity)
    ));
    for (product, runnable) in [
        ("first", false),
        ("second", true),
        ("third", true),
        ("fourth", false),
    ] {
        let point = read_product_wake_target(&mut fixture, product, "shared", "m")
            .await
            .unwrap();
        assert_eq!(
            point.as_ref().map(|target| target.product_id.as_str()),
            runnable.then_some(product)
        );
    }
    let batch = query_as::<Postgres, TargetRow>(&WAKE_TARGETS)
        .bind(
            ["third", "first", "second", "fourth"]
                .map(str::to_owned)
                .to_vec(),
        )
        .bind(vec!["shared".to_owned(); 4])
        .bind(vec!["m".to_owned(); 4])
        .fetch_all(&mut *fixture)
        .await
        .unwrap();
    assert_eq!(
        batch.iter().map(|row| row.2.as_str()).collect::<Vec<_>>(),
        ["third", "second"]
    );
    let all = query_as::<Postgres, TargetRow>(&RUNNABLE_AGENTS)
        .bind(2i64)
        .fetch_all(&mut *fixture)
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|row| row.2.as_str()).collect::<Vec<_>>(),
        ["second", "third"]
    );

    fixture
        .execute("DELETE FROM archive_block WHERE product_id = 'first'")
        .await
        .unwrap();
    async fn one(connection: &mut PgConnection, after: Option<RunnableCursor>) -> RunnablePage {
        let RunnableScan { limit, seek } = RunnableScan::plan(1, after.as_ref()).unwrap();
        read_page(connection, limit, seek).await.unwrap()
    }
    let page = one(&mut fixture, None).await;
    assert_eq!(page.targets[0].product_id, "first");
    let page = one(&mut fixture, page.next_cursor).await;
    assert_eq!(page.targets[0].product_id, "second");
    let page = one(&mut fixture, page.next_cursor).await;
    assert_eq!(page.targets[0].product_id, "third");

    fixture.execute("DELETE FROM lease").await.unwrap();
    let page = one(&mut fixture, None).await;
    assert_eq!(page.targets[0].product_id, "first");
    let page = one(&mut fixture, page.next_cursor).await;
    assert_eq!(page.targets[0].product_id, "second");
    let page = one(&mut fixture, page.next_cursor).await;
    assert_eq!(page.targets[0].product_id, "third");
    let page = one(&mut fixture, page.next_cursor).await;
    assert!(page.targets.is_empty());
    fixture.rollback().await.unwrap();
    }).await;
    super::pg_statement_counts::drop_database(&mut admin, &name, true).await;
    result.unwrap();
}

/// The idle-wake predicate decides which pending deliveries wake an idle agent:
/// only a delivery that asked to wake (`wake`), is of a waking kind, and — unless it is a
/// user message — follows a completed last run. This is checked on real rows through the
/// statements that read it (`wake_targets`, `runnable_agents`, `runnable_page`, the point
/// lookup), not by counting how often the predicate's text appears in the rendered SQL.
#[tokio::test]
async fn postgres_wake_statements_wake_only_idle_wake_deliveries() {
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let name = format!("wake_predicate_{suffix}");
    let options = super::pg_statement_counts::isolate_database(&mut admin, &options, &name).await;
    let result = tokio::spawn(async move {
    let mut connection = PgConnection::connect_with(&options).await.unwrap();
    let mut fixture = connection.begin().await.unwrap();
    fixture.execute(include_str!("schema.sql")).await.unwrap();
    // Five idle agents, one pending delivery each. Only `plain` and `after_completed` are
    // legitimate wake-ups; each of the others fails exactly one half of the predicate.
    fixture
        .execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                 folded_through, rev, agent_rev, inbox_rev, last_outcome)
             SELECT 'fixture', session, 'm', 'created', 'idle', 1, 1, 1, 0, last_outcome
             FROM (VALUES
                     ('plain', NULL::text),
                     ('after_completed', 'completed'),
                     ('not_wake', NULL::text),
                     ('other_kind', NULL::text),
                     ('after_failed', 'failed')
                  ) AS seeds(session, last_outcome);
             INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body,
                                wake, config, request_id, source_principal)
             SELECT 'fixture', session, 'm', 'delivery', kind, '', '', wake, '{}',
                    'delivery', '{}'
             FROM (VALUES
                     ('plain', 'user_message', true),
                     ('after_completed', 'subagent_message', true),
                     ('not_wake', 'user_message', false),
                     ('other_kind', 'hook_injection', true),
                     ('after_failed', 'subagent_message', true)
                  ) AS seeds(session, kind, wake);
             ANALYZE view_agent; ANALYZE inbox;",
        )
        .await
        .unwrap();

    fn sessions(targets: impl IntoIterator<Item = WakeTarget>) -> Vec<String> {
        let mut names: Vec<String> = targets.into_iter().map(|t| t.session_id).collect();
        names.sort();
        names
    }
    let expected = ["after_completed", "plain"];
    let assert_woken = |entry: &str, woken: &[String]| {
        assert_eq!(
            woken, expected,
            "{entry}: only the plain user message and the delivery after a completed run wake"
        );
    };
    let keys = ["after_completed", "after_failed", "not_wake", "other_kind", "plain"];

    // `wake_targets` is a `CROSS JOIN LATERAL` over the requested keys, so a key that
    // fails the predicate is not answered at all — the batch carries only the rows the
    // predicate wakes, in request order (the same contract `postgres_wake_queries_
    // isolate_same_numbered_products` checks, and what the scheduler relies on when a
    // forged hint must wake nothing). So every returned row must be a legitimate wake-up,
    // and both legitimate ones must be present.
    let rows = query_targets(
        &mut fixture,
        vec!["fixture".to_owned(); keys.len()],
        keys.iter().map(|s| (*s).to_owned()).collect(),
        vec!["m".to_owned(); keys.len()],
    )
    .await
    .unwrap();
    let answered: Vec<String> = rows.iter().map(|(session, ..)| session.clone()).collect();
    assert!(
        rows.iter().all(|(_, _, _, idle)| *idle),
        "wake_targets: every answered row is idle (woken), never a row the predicate refused"
    );
    assert_woken("wake_targets", &answered);

    // `runnable_agents`: the patrol lists only agents that may be woken.
    let patrol = query_as::<Postgres, TargetRow>(&RUNNABLE_AGENTS)
        .bind(10i64)
        .fetch_all(&mut *fixture)
        .await
        .unwrap();
    assert_woken("runnable_agents", &sessions(patrol.into_iter().map(target)));

    // `runnable_page`: the unleased page, read to exhaustion one key at a time so a page
    // boundary cannot hide a row.
    let mut paged = Vec::new();
    let mut after: Option<RunnableCursor> = None;
    loop {
        let RunnableScan { limit, seek } = RunnableScan::plan(1, after.as_ref()).unwrap();
        let page = read_page(&mut fixture, limit, seek).await.unwrap();
        let next = page.next_cursor;
        paged.extend(page.targets);
        match next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert_woken("runnable_page", &sessions(paged));

    // The point lookup (the product-scoped statement behind `wake_target`) agrees per key.
    for session in keys {
        let point = read_product_wake_target(&mut fixture, "fixture", session, "m")
            .await
            .unwrap();
        assert_eq!(point.is_some(), expected.contains(&session), "wake_point {session}");
    }
    fixture.rollback().await.unwrap();
    }).await;
    super::pg_statement_counts::drop_database(&mut admin, &name, true).await;
    result.unwrap();
}
