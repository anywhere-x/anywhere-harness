use serde_json::Value;
use sqlx_core::{connection::Connection, executor::Executor, query_scalar::query_scalar};
use sqlx_postgres::PgConnectOptions;

use super::*;

#[path = "../../../../../tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

fn relation_reads(node: &Value, relation: &str, alias: &str) -> u64 {
    let this = if node["Relation Name"] == relation && node["Alias"] == alias {
        node["Actual Loops"].as_u64().unwrap()
    } else {
        0
    };
    this + node["Plans"].as_array().into_iter().flatten()
        .map(|child| relation_reads(child, relation, alias)).sum::<u64>()
}

async fn guard_plan(connection: &mut PgConnection, inputs: &[(&str, &str)]) -> Value {
    // The production statement is prepared verbatim. Only fixture values and
    // the EXPLAIN wrapper differ from the normal Store call.
    let array = |index: usize| {
        let fields = inputs.iter().map(|&(session, agent)| {
            match index {
                0 => format!("'{session}'"),
                1 => format!("'{agent}'"),
                _ => format!("'{session}-{agent}'"),
            }
        }).collect::<Vec<_>>().join(",");
        format!("ARRAY[{fields}]")
    };
    let repeated = |item| format!("ARRAY[{}]", vec![item; inputs.len()].join(","));
    let explain = format!(
        "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT JSON)
         EXECUTE fixture_guard ({}, {}, {}, {}, {}, {}, {}, {}::text[], {}, {}, {}, {})",
        array(0), array(1), array(2), repeated("0"), repeated("'p'"), repeated("'fresh'"),
        repeated("false"), repeated("NULL"), repeated("false"), repeated("false"),
        repeated("false"), repeated("false"),
    );
    let row = query(&explain).fetch_one(connection).await.unwrap();
    let plan: Value = serde_json::from_str(row.try_get_unchecked::<&str, _>(0).unwrap()).unwrap();
    plan[0]["Plan"].clone()
}

#[tokio::test]
async fn postgres_commit_guard_reads_the_main_row_again_only_for_children() {
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse().unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin).await.unwrap();
    assert!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let name = format!("guard_head_{suffix}");
    let options = pg_statement_counts::isolate_database(&mut admin, &options, &name).await;
    let result = tokio::spawn(async move {
        let mut connection = PgConnection::connect_with(&options).await.unwrap();
        connection.execute(include_str!("../../schema.sql")).await.unwrap();
        connection.execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, creation_state,
                                     status, run_id, folded_through, journal_head, rev, agent_rev, inbox_rev)
             SELECT product, 's' || n, agent, CASE WHEN agent = 'c' THEN 'm' END, 'created',
                    'running', 'run', 9, CASE WHEN agent = 'm' THEN base + n ELSE 0 END, 2, 2, 0
             FROM generate_series(1, 512) AS n
             CROSS JOIN (VALUES ('p', 1000), ('other', 9000)) AS tenants(product, base)
             CROSS JOIN (VALUES ('m'), ('c')) AS agents(agent);
             INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
             SELECT product_id, session_id, agent_id, session_id || '-' || agent_id, 'fixture', 9000000000
             FROM view_agent WHERE product_id = 'p';
             ANALYZE view_agent; ANALYZE lease;",
        ).await.unwrap();
        connection.execute(format!(
            "PREPARE fixture_guard (text[], text[], text[], int[], text[], text[], boolean[], text[],
                                    boolean[], boolean[], boolean[], boolean[]) AS {READ_GUARDS}"
        ).as_str()).await.unwrap();

        let single = [("s1", "m")];
        let child = [("s2", "c")];
        let group = [("s1", "m"), ("s2", "m"), ("s3", "m"), ("s4", "m"),
                     ("s5", "m"), ("s6", "m"), ("s7", "m"), ("s8", "m")];
        let mixed = [("s1", "m"), ("s2", "c")];
        let mut observations = Vec::new();
        for mode in ["force_custom_plan", "force_generic_plan"] {
            connection.execute(format!("SET plan_cache_mode = {mode}").as_str()).await.unwrap();
            for (label, inputs, expected_reads) in [
                ("single", single.as_slice(), 0),
                ("group", group.as_slice(), 0),
                ("child", child.as_slice(), 1),
                ("mixed", mixed.as_slice(), 1),
            ] {
                guard_plan(&mut connection, inputs).await; // Warm the same prepared plan.
                let plan = guard_plan(&mut connection, inputs).await;
                let blocks = plan["Shared Hit Blocks"].as_u64().unwrap()
                    + plan["Shared Read Blocks"].as_u64().unwrap();
                let reads = relation_reads(&plan, "view_agent", "main");
                assert_eq!(relation_reads(&plan, "inbox", "i"), 0,
                    "{mode} {label}: a continuing step never probes for notices to retire");
                eprintln!("{mode} {label}: shared buffers={blocks}, extra main probes={reads}");
                assert_eq!(plan["Actual Rows"].as_u64(), Some(inputs.len() as u64), "{plan}");
                observations.push((mode, label, reads, expected_reads));
            }
        }
        let input = |session_id, agent_id, token| GuardInput {
            session_id, agent_id, token, mode: 0, product_id: "p", source_key: "fresh",
            read_mask_config: false, resolves_tools: false, proposed_call: None,
            child_dispatch: false, ends_run: false, prior_answer: false,
        };
        let inputs = [input("s1", "m", "s1-m"), input("s2", "c", "s2-c")];
        let rows = read_guard_rows(&mut connection, &inputs).await.unwrap();
        assert_eq!(rows[0].get::<i64, _>("journal_head"), 1001);
        assert_eq!(rows[1].get::<i64, _>("journal_head"), 1002, "never use the other tenant's 9002");
        connection.execute(
            "UPDATE view_agent SET creation_state = 'pending'
             WHERE product_id = 'p' AND session_id = 's2' AND agent_id = 'm'",
        ).await.unwrap();
        let rows = read_guard_rows(&mut connection, &inputs[1..]).await.unwrap();
        assert_eq!(rows[0].get::<i64, _>("journal_head"), 0, "no created own-product main: fall back to child");

        for (mode, label, observed, expected) in observations {
            assert_eq!(observed, expected, "{mode} {label}: only children need a separate main probe");
        }
    }).await;
    pg_statement_counts::drop_database(&mut admin, &name, true).await;
    result.unwrap();
}
