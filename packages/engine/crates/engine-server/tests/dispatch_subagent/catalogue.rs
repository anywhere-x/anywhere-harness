use super::*;
use anywhere_engine_store::store::child_agent_id_for;

#[tokio::test]
async fn catalogue_dispatch_freezes_each_choice_and_returns_results_after_parent_stop() {
    let mut engine = Engine::start().await;
    let mut model = Responses::start().await;
    let probe = Connection::open(engine._dir.path().join("dispatch.db")).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    probe.execute_batch(
        "CREATE TRIGGER fixture_hold_catalogue_creation BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='create_subagent' BEGIN SELECT RAISE(ABORT, 'hold creation'); END;",
    ).unwrap();
    let created = engine.post("/sessions/create", json!({
        "request_id":"freeze-child-catalogue", "main_agent_id":MAIN,
    })).await;
    let session = created["session_id"].as_str().unwrap();
    let parent_model = model.model("parent", "catalogue-parent");
    let mut child_model = model.model("child", "catalogue-child");
    child_model["temperature"] = json!(0.2);
    child_model["thinking_levels"] = json!([
        {"id":"medium", "extra_body":{"reasoning":{"effort":"medium"}}},
        {"id":"high", "temperature":0.7, "extra_body":{"reasoning":{"effort":"high"}}},
    ]);
    child_model["default_thinking_level"] = json!("medium");
    child_model["context_window_tokens"] = json!(32000);
    let config = |child: &Value| json!({
        "agent":{"model_policy":{"model_id":"parent"}, "tools":[TOOL]},
        "models":[parent_model, child],
        "permission":{"preset":"readonly"},
        "subagents":[{"name":"explore", "description":"Fixture task", "model_policy":"automatic"}],
    });
    let first_config = config(&child_model);
    engine.post("/sessions/inputs/submit", json!({
        "session_id":session, "request_id":"initial",
        "input":{"kind":"message", "text":PARENT_SEED},
        "config":first_config,
    })).await;
    let mut parent = model.next().await;

    for (call, model_id, level) in [
        ("unknown-model", "absent", "high"),
        ("unknown-level", "child", "absent"),
    ] {
        parent.dispatch(call, &json!({
            "template":"explore", "task":CHILD_TASK, "model":format!("{model_id}:{level}"),
        }));
        parent = model.next().await;
        assert!(model_tool_result(&parent.request, call).contains("invalid_params"));
        let child = child_agent_id_for(session, call).unwrap();
        assert!(engine.journal(session, &child).is_empty());
        let effects: i64 = engine.db.query_row(
            "SELECT (SELECT count(*) FROM delivery_outbox
                      WHERE product_id=?1 AND session_id=?2 AND target_agent=?3)
                  + (SELECT count(*) FROM view_agent
                      WHERE product_id=?1 AND session_id=?2 AND agent_id=?3)",
            [PRODUCT, session, &child], |row| row.get(0),
        ).unwrap();
        assert_eq!(effects, 0);
    }
    let tasks = [
        ("medium-task", "medium", "Use the explicitly selected model and thinking level"),
        ("high-task", "high", "Use the alternate thinking level"),
    ];
    for (call, level, task) in tasks {
        parent.dispatch(call, &json!({"template":"explore", "task":task,"model":format!("child:{level}")}));
        parent = model.next().await;
        assert!(model_tool_result(&parent.request, call).contains("dispatched"));
        let child = child_agent_id_for(session, call).unwrap();
        let frozen: String = engine.db.query_row(
            "SELECT content FROM delivery_outbox
             WHERE product_id=?1 AND session_id=?2 AND target_agent=?3 AND kind='create_subagent'",
            [PRODUCT, session, &child], |row| row.get(0),
        ).unwrap();
        let frozen: Value = serde_json::from_str(&frozen).unwrap();
        let selection = &frozen["data"]["dispatch"]["config"];
        assert_eq!(selection["model"]["id"], "child");
        assert_eq!(selection["model"]["thinking_level"], level);
        assert_eq!(selection["model"]["temperature"], if level == "medium" { json!(0.2) } else { json!(0.7) });
        assert_eq!(selection["context"]["window"], 32000);
    }
    let live_parent = LiveRun::read(&engine.db, session, MAIN);
    assert_eq!(engine.post("/sessions/stop", json!({
        "session_id":session, "run_id":live_parent.id,
    })).await["status"], "accepted");
    timeout(BUDGET, parent.reply.closed()).await.unwrap();
    assert_eq!(one(&engine.journal(session, MAIN), "run.ended").content["outcome"], "interrupted");

    child_model["id"] = json!("replacement");
    child_model["name"] = json!("unselected-replacement");
    engine.post("/sessions/inputs/submit", json!({
        "session_id":session, "request_id":"replace-catalogue",
        "input":{"kind":"config_update"}, "config":config(&child_model),
    })).await;
    eventually("replacement catalogue in parent's configuration", || {
        engine.db.query_row(
            "SELECT 1 FROM view_agent WHERE product_id=?1 AND session_id=?2 AND agent_id=?3
             AND json_extract(config, '$.models[1].id')='replacement'",
            [PRODUCT, session, MAIN], |_| Ok(()),
        ).optional().unwrap()
    }).await;
    engine = engine.restart().await;
    probe.execute_batch("DROP TRIGGER fixture_hold_catalogue_creation;").unwrap();

    let mut seen = Vec::new();
    for _ in tasks {
        let child = model.next().await;
        assert_eq!(child.request["model"], "catalogue-child");
        let level = child.request["reasoning"]["effort"].as_str().unwrap();
        assert_eq!(child.request["temperature"], if level == "medium" { json!(0.2) } else { json!(0.7) });
        let (call, _, task) = tasks.into_iter().find(|(_, expected, _)| *expected == level)
            .expect("one of the frozen thinking levels");
        assert!(!seen.contains(&call));
        seen.push(call);
        assert!(child.request["input"].to_string().contains(task));
        child.finish(CHILD_RESULT);
    }

    let opening = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    assert_eq!(opening["snapshot"]["subagents"].as_array().unwrap().len(), 2);
    for (call, level, _) in tasks {
        let child = child_agent_id_for(session, call).unwrap();
        let read = engine.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":child})).await;
        let agent = &read["snapshot"]["agents"][0];
        assert_eq!(agent["agent_id"], child);
        assert_eq!(agent["model"]["id"], "child");
        assert_eq!(agent["model"]["thinking_level"], level);
        let request_id = eventually("result in stopped parent's inbox", || {
            engine.db.query_row(
                "SELECT request_id FROM inbox
                 WHERE product_id=?1 AND session_id=?2 AND agent_id=?3 AND kind='subagent_result'
                   AND json_extract(origin, '$.agent_id')=?4",
                [PRODUCT, session, MAIN, &child], |row| row.get::<_, String>(0),
            ).optional().unwrap()
        }).await;
        let rows = engine.journal(session, &child);
        let ended = one(&rows, "run.ended");
        assert_eq!(ended.content["outcome"], "completed");
        assert_eq!(request_id, format!("d-{session}-{child}-{}-return_result", ended.seq));
    }
    let rows = engine.journal(session, MAIN);
    assert_eq!(one(&rows, "run.ended").content["outcome"], "interrupted");
    engine.stop().await;
}
