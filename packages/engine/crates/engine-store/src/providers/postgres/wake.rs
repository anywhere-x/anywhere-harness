use std::sync::LazyLock;

use sqlx_core::query_as::query_as;
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    RunnableCursor, RunnablePage, StoreError, WakeLookup, WakeStore, WakeTarget, valid_identifier,
    wake::{MAX_RUNNABLE_AGENTS, wake_keys},
};

use super::{PostgresProvider, database::comparison_now};

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "../../../tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

static PRODUCT_WAKE_TARGET: LazyLock<String> = LazyLock::new(|| comparison_query(include_str!("wake_point.sql")));
static RUNNABLE_AGENTS: LazyLock<String> = LazyLock::new(|| comparison_query(include_str!("wake_patrol.sql")));

fn comparison_query(sql: &str) -> String {
    sql.replace(
        "EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision",
        comparison_now!("statement_timestamp"),
    )
}

static LEGACY_WAKE_TARGET: LazyLock<String> = LazyLock::new(|| {
    let point = PRODUCT_WAKE_TARGET.replace("$3", "subject.product_id");
    format!(
        "WITH subjects AS MATERIALIZED (
             SELECT product_id FROM view_agent WHERE session_id = $1 AND agent_id = $2
               AND creation_state = 'created' LIMIT 2
         )
         SELECT subject.product_id, target.product_id IS NOT NULL AS runnable
         FROM subjects AS subject
         LEFT JOIN LATERAL ({point}) AS target ON true"
    )
});

static WAKE_TARGETS: LazyLock<String> = LazyLock::new(|| {
    // LIMIT 1 keeps the planner on an indexed lookup for each requested key.
    let point = PRODUCT_WAKE_TARGET.replace(
        "a.session_id = $1 AND a.agent_id = $2 AND a.product_id = $3",
        "a.session_id = requested.session_id AND a.agent_id = requested.agent_id
           AND a.product_id = requested.product_id",
    );
    format!(
        "SELECT target.session_id, target.agent_id, target.product_id, target.idle
         FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY
              AS requested(product_id, session_id, agent_id, ordinal)
         CROSS JOIN LATERAL ({point} LIMIT 1) AS target
         ORDER BY requested.ordinal"
    )
});

// The LATERAL point lookup keeps the expired lease range as the driving stream.
macro_rules! expired_page_sql {
    ($seek:literal) => {
        concat!(
            "SELECT l.session_id, l.agent_id, a.product_id, l.expires_at FROM lease AS l
             CROSS JOIN LATERAL (
                 SELECT a.product_id FROM view_agent AS a
                 WHERE a.session_id = l.session_id AND a.agent_id = l.agent_id
                   AND a.product_id = l.product_id
                   AND a.creation_state = 'created'
                   AND ((a.status = 'running' AND a.blocks IS NULL) OR (a.status = 'idle' AND EXISTS (
                       SELECT 1 FROM inbox i WHERE i.session_id = a.session_id AND i.agent_id = a.agent_id
                         AND i.product_id = a.product_id
                         AND i.wake AND i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')
                         AND (i.kind = 'user_message' OR COALESCE(a.last_outcome = 'completed', true))
                   )))
                   AND NOT EXISTS (SELECT 1 FROM archive_block b
                                   WHERE b.product_id = a.product_id AND b.session_id = a.session_id)
                 LIMIT 1
             ) AS a
             WHERE l.expires_at <= ", comparison_now!("statement_timestamp"), " ",
            $seek,
            " ORDER BY l.expires_at, l.session_id, l.agent_id, l.product_id LIMIT $1"
        )
    };
}

// The scalar Boolean subqueries keep eligibility checks as point probes while
// the ordered index ranges supply candidates. Flattening these checks into
// joins can rescan the entire lease table on every page.
macro_rules! unleased_page_sql {
    ($remaining:literal, $running_seek:literal, $idle_seek:literal) => {
        concat!(
            "WITH candidates AS MATERIALIZED (
              SELECT session_id, agent_id, product_id FROM (
               (SELECT a.session_id, a.agent_id, a.product_id FROM view_agent AS a
                WHERE a.creation_state = 'created' AND a.status = 'running' AND a.blocks IS NULL ",
            $running_seek,
            " AND NOT (SELECT EXISTS (SELECT 1 FROM archive_block b
                                      WHERE b.product_id = a.product_id AND b.session_id = a.session_id))
                AND NOT (SELECT EXISTS (SELECT 1 FROM lease l
                                        WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                                          AND l.product_id = a.product_id))
                ORDER BY a.session_id, a.agent_id, a.product_id LIMIT ", $remaining, ")
               UNION ALL
               (SELECT DISTINCT ON (i.session_id, i.agent_id, i.product_id)
                        i.session_id, i.agent_id, i.product_id
                FROM inbox AS i WHERE i.wake
                  AND i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process') ",
            $idle_seek,
            " AND (SELECT EXISTS (
                    SELECT 1 FROM view_agent AS a WHERE a.session_id = i.session_id AND a.agent_id = i.agent_id
                      AND a.product_id = i.product_id
                      AND a.creation_state = 'created' AND a.status = 'idle'
                      AND (i.kind = 'user_message' OR COALESCE(a.last_outcome = 'completed', true))
                ))
                AND NOT (SELECT EXISTS (SELECT 1 FROM archive_block b
                                        WHERE b.product_id = i.product_id AND b.session_id = i.session_id))
                AND NOT (SELECT EXISTS (SELECT 1 FROM lease l
                                        WHERE l.session_id = i.session_id AND l.agent_id = i.agent_id
                                          AND l.product_id = i.product_id))
                ORDER BY i.session_id, i.agent_id, i.product_id LIMIT ", $remaining, ")
              ) AS eligible ORDER BY session_id, agent_id, product_id LIMIT ", $remaining, "
             )
             SELECT session_id, agent_id, product_id, NULL::double precision AS expires_at FROM candidates
             ORDER BY session_id, agent_id, product_id"
        )
    };
}

// Keep both streams in one statement snapshot, with one database comparison
// clock. A full expired page gives the unleased stream a zero limit, so its
// underlying indexes are not read. The final sort sees at most one page.
macro_rules! mixed_page_sql {
    ($expired_seek:literal) => {
        concat!(
            "WITH expired AS MATERIALIZED (", expired_page_sql!($expired_seek), "),
                  remaining AS (SELECT $1 - count(*) AS n FROM expired)
             SELECT session_id, agent_id, product_id, expires_at FROM expired
             UNION ALL
             SELECT session_id, agent_id, product_id, expires_at FROM (",
                unleased_page_sql!("(SELECT n FROM remaining)", "", ""),
            ") AS unleased
             ORDER BY expires_at NULLS LAST, session_id, agent_id, product_id"
        )
    };
}

const RUNNABLE_FIRST: &str = mixed_page_sql!("");
const RUNNABLE_AFTER_EXPIRED: &str = mixed_page_sql!(
    "AND (l.expires_at, l.session_id, l.agent_id, l.product_id) > ($2, $3, $4, $5)"
);
const UNLEASED_AFTER: &str = unleased_page_sql!(
    "$1",
    "AND (a.session_id, a.agent_id, a.product_id) > ($2, $3, $4)",
    "AND (i.session_id, i.agent_id, i.product_id) > ($2, $3, $4)"
);

type TargetRow = (String, String, String);

impl WakeStore for PostgresProvider {
    async fn wake_targets(
        &self,
        targets: &[WakeLookup<'_>],
    ) -> Result<Vec<WakeTarget>, StoreError> {
        let keys = wake_keys(targets)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let products: Vec<_> = keys
            .iter()
            .map(|lookup| lookup.product_id.to_owned())
            .collect();
        let sessions: Vec<_> = keys
            .iter()
            .map(|lookup| lookup.session_id.to_owned())
            .collect();
        let agents: Vec<_> = keys
            .iter()
            .map(|lookup| lookup.agent_id.to_owned())
            .collect();
        let rows = self.read(move |connection| {
            Box::pin(query_targets(connection, products, sessions, agents))
        })
        .await?;
        // Only scheduler reads publish routing hints. Admission and delivery
        // use the same SQL inside a transaction that can still roll back.
        Ok(rows.into_iter().map(|(session, agent, product, idle)| {
            let target = target((session, agent, product));
            self.starts.note_mixed_wake(&target, idle);
            target
        }).collect())
    }

    async fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> Result<RunnablePage, StoreError> {
        if limit == 0 {
            return Ok(RunnablePage::default());
        }
        let limit = limit.min(MAX_RUNNABLE_AGENTS);
        let after = after.cloned();
        self.read(move |connection| Box::pin(read_page(connection, limit, after)))
            .await
    }

    async fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<WakeTarget>, StoreError> {
        if ![session_id, agent_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let session_id = session_id.to_owned();
        let agent_id = agent_id.to_owned();
        self.read(move |connection| {
            Box::pin(async move { read_wake_target(connection, &session_id, &agent_id).await })
        })
        .await
    }

    async fn runnable_agents(&self, limit: usize) -> Result<Vec<WakeTarget>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(MAX_RUNNABLE_AGENTS) as i64;
        self.read(move |connection| {
            Box::pin(async move {
                let rows = query_as::<Postgres, TargetRow>(&RUNNABLE_AGENTS)
                    .bind(limit)
                    .fetch_all(connection)
                    .await
                    .map_err(StoreError::backend)?;
                Ok(rows.into_iter().map(target).collect())
            })
        })
        .await
    }
}

pub(super) async fn read_wake_target(
    connection: &mut PgConnection,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<WakeTarget>, StoreError> {
    let rows = query_as::<Postgres, (String, bool)>(&LEGACY_WAKE_TARGET)
        .bind(session_id)
        .bind(agent_id)
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)?;
    match rows.as_slice() {
        [(product, true)] => Ok(Some(target((
            session_id.to_owned(),
            agent_id.to_owned(),
            product.clone(),
        )))),
        [] | [(_, false)] => Ok(None),
        _ => Err(StoreError::InvalidIdentity),
    }
}

pub(super) async fn read_product_wake_targets(
    connection: &mut PgConnection,
    products: Vec<String>, sessions: Vec<String>, agents: Vec<String>,
) -> Result<Vec<WakeTarget>, StoreError> {
    let rows = query_targets(connection, products, sessions, agents).await?;
    Ok(rows.into_iter().map(|(session, agent, product, ..)| target((session, agent, product))).collect())
}

async fn query_targets(
    connection: &mut PgConnection,
    products: Vec<String>, sessions: Vec<String>, agents: Vec<String>,
) -> Result<Vec<(String, String, String, bool)>, StoreError> {
    query_as::<Postgres, (String, String, String, bool)>(&WAKE_TARGETS)
        .bind(products)
        .bind(sessions)
        .bind(agents)
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)
}

pub(super) async fn read_product_wake_target(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<WakeTarget>, StoreError> {
    let row = query_as::<Postgres, TargetRow>(&PRODUCT_WAKE_TARGET)
        .bind(session_id)
        .bind(agent_id)
        .bind(product_id)
        .fetch_optional(connection)
        .await
        .map_err(StoreError::backend)?;
    Ok(row.map(target))
}

async fn read_page(
    connection: &mut PgConnection,
    limit: usize,
    after: Option<RunnableCursor>,
) -> Result<RunnablePage, StoreError> {
    let statement = match &after {
        None => RUNNABLE_FIRST,
        Some(cursor) if cursor.expires_at.is_some() => RUNNABLE_AFTER_EXPIRED,
        Some(_) => UNLEASED_AFTER,
    };
    let mut query = query_as::<Postgres, (String, String, String, Option<f64>)>(statement)
        .bind(limit as i64);
    if let Some(cursor) = after {
        if let Some(at) = cursor.expires_at {
            query = query.bind(at);
        }
        query = query
            .bind(cursor.session_id)
            .bind(cursor.agent_id)
            .bind(cursor.product_id);
    }
    let rows = query
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)?;
    let mut expired = Vec::new();
    let mut unleased = Vec::new();
    for (session, agent, product, expiry) in rows {
        let target = target((session, agent, product));
        match expiry {
            Some(at) => expired.push((target, at)),
            None => unleased.push(target),
        }
    }
    Ok(RunnablePage::from_targets(limit, expired, unleased))
}

fn target((session_id, agent_id, product_id): TargetRow) -> WakeTarget {
    WakeTarget {
        session_id,
        agent_id,
        product_id,
    }
}

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests {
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
        let page = read_page(&mut fixture, 1, None).await.unwrap();
        assert_eq!(page.targets[0].product_id, "first");
        let page = read_page(&mut fixture, 1, page.next_cursor).await.unwrap();
        assert_eq!(page.targets[0].product_id, "second");
        let page = read_page(&mut fixture, 1, page.next_cursor).await.unwrap();
        assert_eq!(page.targets[0].product_id, "third");

        fixture.execute("DELETE FROM lease").await.unwrap();
        let page = read_page(&mut fixture, 1, None).await.unwrap();
        assert_eq!(page.targets[0].product_id, "first");
        let page = read_page(&mut fixture, 1, page.next_cursor).await.unwrap();
        assert_eq!(page.targets[0].product_id, "second");
        let page = read_page(&mut fixture, 1, page.next_cursor).await.unwrap();
        assert_eq!(page.targets[0].product_id, "third");
        let page = read_page(&mut fixture, 1, page.next_cursor).await.unwrap();
        assert!(page.targets.is_empty());
        fixture.rollback().await.unwrap();
        }).await;
        super::pg_statement_counts::drop_database(&mut admin, &name, true).await;
        result.unwrap();
    }
}
