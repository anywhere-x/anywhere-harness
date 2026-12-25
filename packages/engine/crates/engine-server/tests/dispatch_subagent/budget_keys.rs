//! Unknown budget keys are refused when the configuration is loaded, for the
//! main budget and for every subagent definition, by one shared check.

use super::{Engine, MAIN, Responses, StatusCode, Value, eventually, json};

// @scenario config-budget-fallback@9750d046bb128df4
// @proves CF-01 CF-11
#[tokio::test]
async fn unknown_budget_keys_are_refused_at_load_for_the_main_and_every_subagent_budget() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine
        .post(
            "/sessions/create",
            json!({"request_id":"budget-keys", "main_agent_id":MAIN}),
        )
        .await;
    let session = created["session_id"].as_str().unwrap();
    let model_config = model.model("budget-keys-id", "budget-keys");
    let persisted = |table: &str| -> i64 {
        engine
            .db
            .query_row(
                &format!("SELECT count(*) FROM {table} WHERE session_id=?1"),
                [&session],
                |row| row.get(0),
            )
            .unwrap()
    };
    let effective = || -> Value {
        let raw: String = engine
            .db
            .query_row(
                "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2",
                [&session, MAIN],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str::<Value>(&raw).unwrap()
    };
    let definitions = |index: usize, budget: Value| {
        let mut definitions = json!([
            {"name":"first", "description":"Inspect the first synthetic fixture"},
            {"name":"second", "description":"Inspect the second synthetic fixture"},
        ]);
        definitions[index]["budget"] = budget;
        definitions
    };
    // Each refused request: its request id, the config, and the location the
    // detail must start with and the key it must name.
    let refusal = |request_id: &'static str,
                   config: Value,
                   location: &'static str,
                   key: &'static str| { (request_id, config, location, key) };
    let base = || json!({
        "agent":{"model_policy":{"model_id":"budget-keys-id"}, "tools":[]},
        "models":[model_config],
        "permission":{"preset":"readonly"}
    });
    let main = |budget: Value| {
        let mut config = base();
        config["agent"]["budget"] = budget;
        config
    };
    let child = |definitions: Value| {
        let mut config = base();
        config["subagents"] = definitions;
        config
    };
    let message = |request_id: &str, config: &Value| json!({
        "session_id":session, "request_id":request_id,
        "input":{"kind":"message","text":"Check the configured budget"}, "config":config,
    });

    // 1. A key outside the two budget keys in the main budget is a load error
    //    that names the key. The removed token and cost budgets count as
    //    unknown, and so does a misspelling of a real key.
    // 2. The same key set governs every subagent definition's budget, and the
    //    refusal locates the definition as well as the key.
    let refused = [
        refusal(
            "main-tokens",
            main(json!({"max_tokens":4096})),
            "agent.budget",
            "max_tokens",
        ),
        refusal(
            "main-cost",
            main(json!({"max_cost_usd":1.5})),
            "agent.budget",
            "max_cost_usd",
        ),
        refusal(
            "main-misspelt",
            main(json!({"max_step":20})),
            "agent.budget",
            "max_step",
        ),
        refusal(
            "main-mixed",
            main(json!({"max_steps":20, "max_wall_s":600, "max_tokens":1})),
            "agent.budget",
            "max_tokens",
        ),
        refusal(
            "child-first",
            child(definitions(0, json!({"max_tokens":8}))),
            "subagents[0].budget",
            "max_tokens",
        ),
        refusal(
            "child-second",
            child(definitions(1, json!({"max_wall_s":30, "max_cost_usd":2}))),
            "subagents[1].budget",
            "max_cost_usd",
        ),
    ];
    let journal_before = persisted("journal");
    let inbox_before = persisted("inbox");
    for (request_id, config, location, key) in &refused {
        let (status, rejected) = engine
            .post_response(
                "/sessions/inputs/submit",
                message(request_id, config),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{request_id}: {rejected}");
        assert_eq!(
            rejected["error"]["code"], "INVALID_CONFIG",
            "{request_id}: {rejected}"
        );
        let detail = rejected["error"]["message"].as_str().unwrap();
        assert!(detail.starts_with(location), "{request_id}: {detail}");
        assert!(
            detail.contains(&format!("`{key}`")),
            "{request_id}: {detail}"
        );
    }
    // Every refusal happens before the write boundary: nothing was queued and
    // no fact was written, so a misspelled key never reaches a run.
    assert_eq!(
        persisted("inbox") - inbox_before,
        0,
        "a refused request queues nothing"
    );
    assert_eq!(
        persisted("journal") - journal_before,
        0,
        "a refused request writes no fact"
    );

    // 3. The two real keys, an explicit null and an omitted budget all load,
    //    and the check leaves their existing meaning alone: the product's
    //    declaration is stored exactly as sent.
    let accepted: [(&str, Value, Value); 2] = [
        ("accepted-omitted", base(), Value::Null),
        (
            "accepted-keys",
            {
                let mut config = main(json!({"max_steps":500, "max_wall_s":Value::Null}));
                config["subagents"] = definitions(1, json!({"max_steps":20}));
                config
            },
            json!({"max_steps":500, "max_wall_s":Value::Null}),
        ),
    ];
    for (index, (request_id, config, expected_budget)) in accepted.into_iter().enumerate() {
        let receipt = engine
            .post(
                "/sessions/inputs/submit",
                message(request_id, &config),
            )
            .await;
        assert_eq!(receipt, json!({"request_id":request_id,"status":"accepted"}));
        model.next().await.finish("Budget accepted");
        // The configuration becomes effective when the message is read, which
        // is the same commit that ends this one-step run.
        eventually(&format!("{request_id} is read and its run ends"), || {
            let rows = engine.journal(session, MAIN);
            let read = rows
                .iter()
                .any(|row| row.kind == "input.received" && row.content["request_id"] == request_id);
            let ended = rows.iter().filter(|row| row.kind == "run.ended").count() == index + 1;
            (read && ended).then_some(())
        })
        .await;
        assert_eq!(effective()["agent"]["budget"], expected_budget, "{request_id}");
    }
    // The refused requests changed nothing and were never read: the effective
    // configuration is the last accepted one.
    let never_read = engine
        .journal(session, MAIN)
        .into_iter()
        .filter(|row| row.kind == "input.received")
        .any(|row| {
            row.content["request_id"]
                .as_str()
                .is_some_and(|request_id| {
                    request_id.starts_with("main-") || request_id.starts_with("child-")
                })
        });
    assert!(!never_read, "a refused request is never read");
    engine.stop().await;
}
