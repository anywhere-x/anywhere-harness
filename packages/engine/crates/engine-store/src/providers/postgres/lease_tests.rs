use serde_json::Value;
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_scalar::query_scalar,
    row::Row,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

use super::*;

async fn explain_fixture(connection: &mut PgConnection, execution: &str) -> Value {
    let explain = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, BUFFERS, FORMAT JSON) {execution}");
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

// Enough rows that the planner's cost model prefers an index over a scan
// only when one fits the predicate; on an empty table every plan is a
// Seq Scan and the assertion would prove nothing.
async fn populated_fixture(
    options: &PgConnectOptions,
    name: &str,
) -> (PgConnection, String, PgConnectOptions) {
    let mut admin = PgConnection::connect_with(options).await.unwrap();
    let suffix: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let name = format!("{name}_{suffix}");
    let options = super::pg_statement_counts::isolate_database(&mut admin, options, &name).await;
    (admin, name, options)
}

// The lease claim's owner read names the agent by (session_id, agent_id) and
// has no product to narrow on, so it cannot use the primary key. Without an
// index leading with the local identity, every `open_run` (run.rs) turned
// into a sequential scan of view_agent. Lock the plan: the owner CTE must
// reach view_agent through view_agent_local_identity and no node may scan it
// sequentially, under both plan-cache modes.
// @proves DB-04
#[tokio::test]
async fn postgres_lease_claim_owner_read_uses_the_local_identity_index() {
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let (mut admin, name, options) = populated_fixture(&options, "lease_owner_plan").await;
    let result = tokio::spawn(async move {
        let mut connection = PgConnection::connect_with(&options).await.unwrap();
        let mut fixture = connection.begin().await.unwrap();
        fixture.execute(include_str!("schema.sql")).await.unwrap();
        fixture
            .execute(
                "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                         folded_through, rev, agent_rev, inbox_rev)
                 SELECT 's' || lpad(n::text, 5, '0'), 'm', 'fixture', 'created', 'idle', 1, 1, 1, 0
                 FROM generate_series(1, 20000) n;
                 INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
                 SELECT product_id, session_id, agent_id, 'fixture', 'holder', 5 FROM view_agent;
                 ANALYZE view_agent; ANALYZE lease; ANALYZE archive_block;",
            )
            .await
            .unwrap();
        fixture
            .execute(format!("PREPARE claim (text, text, text, double precision, text) AS {ACQUIRE_UNDER}").as_str())
            .await
            .unwrap();
        for mode in ["force_custom_plan", "force_generic_plan"] {
            fixture
                .execute(format!("SET LOCAL plan_cache_mode = {mode}").as_str())
                .await
                .unwrap();
            // A session in the middle of the populated range: the owner CTE must find
            // exactly one row through the index and the claim must then report Busy,
            // since every lease above is still live (expires_at = 5 is in the future
            // against the test clock, which starts at 0).
            let raw = explain_fixture(
                &mut fixture,
                "EXECUTE claim ('s10000', 'm', 'challenger', 30, 'fixture')",
            )
            .await;
            let root = &raw[0]["Plan"];
            let owner_nodes: Vec<&Value> = plan_nodes(root)
                .filter(|node| node["Relation Name"] == "view_agent")
                .collect();
            assert!(
                !owner_nodes.is_empty(),
                "{mode}: the owner CTE must read view_agent: {raw}"
            );
            for node in &owner_nodes {
                assert_eq!(
                    node["Index Name"], "view_agent_local_identity",
                    "{mode}: the owner read must use the local identity index: {raw}"
                );
                assert!(
                    matches!(node["Node Type"].as_str(), Some("Index Scan" | "Index Only Scan")),
                    "{mode}: {} is not an index scan: {raw}",
                    node["Node Type"]
                );
                let condition = node["Index Cond"].as_str().unwrap_or_default();
                assert!(
                    condition.contains("session_id =") && condition.contains("agent_id ="),
                    "{mode}: the index must be probed on the local identity: {raw}"
                );
                assert_eq!(node["Actual Rows"].as_f64(), Some(1.0), "{raw}");
                // A probe by its leading columns reads a few index pages; the
                // whole-index walk this index prevents reads one page per
                // leaf (see the contrast test below), so bound it tightly.
                // Both counters are always present on an EXPLAIN node; a missing
                // one must fail here, not count as zero and satisfy the bound.
                let pages = node["Shared Hit Blocks"]
                    .as_u64()
                    .unwrap_or_else(|| panic!("{mode}: EXPLAIN node has no Shared Hit Blocks: {raw}"))
                    + node["Shared Read Blocks"]
                        .as_u64()
                        .unwrap_or_else(|| panic!("{mode}: EXPLAIN node has no Shared Read Blocks: {raw}"));
                assert!(pages <= 8, "{mode}: an indexed probe must not walk the index: {pages} pages: {raw}");
            }
            assert!(
                plan_nodes(root).all(|node| node["Relation Name"] != "lease" || node["Node Type"] != "Seq Scan"),
                "{raw}"
            );
            assert_eq!(root["Actual Rows"].as_u64(), Some(1), "{raw}");
            eprintln!("{mode}: owner CTE reached view_agent by Index Scan on view_agent_local_identity");
        }
        fixture.rollback().await.unwrap();
    })
    .await;
    super::pg_statement_counts::drop_database(&mut admin, &name, true).await;
    result.unwrap();
}

// The same owner read without the index must not find another index that
// serves it by (session_id, agent_id): the primary key lists those columns
// only after product_id, so PostgreSQL walks the whole primary-key index and
// filters — one buffer per leaf page, growing with every agent in the
// database, on every claim. Measured on 20000 rows: 3 pages with
// view_agent_local_identity, 100 without. This test fails for the right
// reason on a schema built before the index existed.
#[tokio::test]
async fn postgres_lease_claim_owner_read_without_the_index_walks_the_primary_key() {
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let (mut admin, name, options) = populated_fixture(&options, "lease_owner_without").await;
    let result = tokio::spawn(async move {
        let mut connection = PgConnection::connect_with(&options).await.unwrap();
        let mut fixture = connection.begin().await.unwrap();
        fixture.execute(include_str!("schema.sql")).await.unwrap();
        fixture.execute("DROP INDEX view_agent_local_identity").await.unwrap();
        fixture
            .execute(
                "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                         folded_through, rev, agent_rev, inbox_rev)
                 SELECT 's' || lpad(n::text, 5, '0'), 'm', 'fixture', 'created', 'idle', 1, 1, 1, 0
                 FROM generate_series(1, 20000) n;
                 ANALYZE view_agent;",
            )
            .await
            .unwrap();
        // The owner CTE verbatim from ACQUIRE_UNDER, with its parameters inlined.
        let owner_read = "WITH owner AS MATERIALIZED (
             SELECT a.product_id FROM view_agent AS a
             WHERE a.session_id = 's10000' AND a.agent_id = 'm' AND a.creation_state = 'created'
             ORDER BY (a.product_id = 'fixture') DESC LIMIT 1
         ) SELECT product_id FROM owner";
        let raw = explain_fixture(&mut fixture, owner_read).await;
        let root = &raw[0]["Plan"];
        let scan = plan_nodes(root)
            .find(|node| node["Relation Name"] == "view_agent")
            .unwrap_or_else(|| panic!("the owner CTE must read view_agent: {raw}"));
        assert_eq!(scan["Index Name"], "view_agent_pkey", "{raw}");
        assert_ne!(scan["Index Name"], "view_agent_local_identity", "{raw}");
        let pages = scan["Shared Hit Blocks"].as_u64().unwrap_or_default()
            + scan["Shared Read Blocks"].as_u64().unwrap_or_default();
        assert!(
            pages >= 20,
            "without the index the owner read must walk the primary key, one page per leaf: {pages} pages: {raw}"
        );
        assert_eq!(scan["Actual Rows"].as_f64(), Some(1.0), "{raw}");
        eprintln!("without the index the owner CTE walks view_agent_pkey: {pages} buffer pages for one row");
        fixture.rollback().await.unwrap();
    })
    .await;
    super::pg_statement_counts::drop_database(&mut admin, &name, true).await;
    result.unwrap();
}
