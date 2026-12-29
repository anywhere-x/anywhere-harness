use super::*;
use anywhere_engine_store::store::child_agent_id_for;

const SEND: &str = "SendSubagentMessage";

fn with_levels(mut model: Value, window: u64) -> Value {
    model["thinking_levels"] = json!([
        {"id":"medium","extra_body":{"reasoning":{"effort":"medium"}}},
        {"id":"high","extra_body":{"reasoning":{"effort":"high"}}},
    ]);
    model["default_thinking_level"] = json!("medium");
    model["context_window_tokens"] = json!(window);
    model
}

fn assert_result(turn: &Turn, call: &str, expected: &str) {
    let result = model_tool_result(&turn.request, call);
    assert!(result.contains(expected), "{call}: {result}");
}

#[tokio::test]
async fn explicit_model_selection_requires_a_policy_only_for_fixed() {
    let engine = Engine::start().await;
    let model = Responses::start().await;
    let created = engine.post("/sessions/create", json!({
        "request_id":"model-selection-shapes","main_agent_id":MAIN,
    })).await;
    let session = created["session_id"].as_str().unwrap();
    for (index, fields, field) in [
        (0, json!({"model_selection":"automatic"}), "model_selection"),
        (1, json!({"model_policy":"inherit"}), "model_policy"),
        (2, json!({"model_policy":"fixed"}), "model_policy"),
        (3, json!({"model_policy":{}}), "model_policy.model_id"),
        (4, json!({"model_policy":true}), "model_policy"),
        (5, json!({"model_policy":null}), "model_policy"),
    ] {
        let mut child = json!({"name":"helper","description":"Fixture helper"});
        child.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
        let (status, body) = engine.post_response("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":format!("shape-{index}"),
            "input":{"kind":"message","text":PARENT_SEED},
            "config":{
                "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL]},
                "models":[model.model("parent", "parent")],
                "subagents":[child],"permission":{"preset":"readonly"},
            },
        })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"]["code"], "INVALID_CONFIG", "{body}");
        assert!(body["error"].to_string().contains(field), "{body}");
    }
    assert!(engine.journal(session, MAIN).iter().all(|fact| fact.kind != "input.received"));
    engine.stop().await;
}

// @scenario subagent-model-selection-policy@d4c479bcb334841c
// @scenario subagent-model-reference@45e6248c631986fb
// @proves SA-17 BL-01 BL-05
#[tokio::test]
async fn explicit_selection_checks_dispatch_and_survives_definition_changes() {
    let mut engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut child_peer = Responses::start().await;
    let parent = with_levels(parent_peer.model("parent", "parent"), 64000);
    let replacement = with_levels(parent_peer.model("replacement", "replacement"), 96000);
    let chosen = with_levels(child_peer.model("chosen", "chosen"), 48000);
    let alternative = with_levels(child_peer.model("alternative", "alternative"), 32000);
    let config = |agent: Value, subagents: Value, scope: Value| json!({
        "agent":agent,
        "models":[parent,replacement,chosen,alternative],
        "subagent_model_ids":scope,
        "subagents":subagents,
        "permission":{"preset":"readonly"},
    });
    let agent = json!({"model_policy":{"model_id":"parent","thinking_level":"high"},
                       "context":{"window":55000},"tools":[TOOL,SEND]});
    let definitions = json!([
        {"name":"auto","description":"Automatic fixture","model_policy":"automatic"},
        {"name":"fixed","description":"Fixed fixture","model_policy":{"model_id":"chosen","thinking_level":"high"}},
        {"name":"inherit","description":"Inherited fixture","model_policy":"inheritFixed","context":{"window":12000}},
        {"name":"legacy","description":"Legacy fixture"},
    ]);
    let probe = Connection::open(engine._dir.path().join("dispatch.db")).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    probe.execute_batch(
        "CREATE TRIGGER fixture_hold_model_selection BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='create_subagent' BEGIN SELECT RAISE(ABORT, 'hold creation'); END;
         CREATE TRIGGER fixture_hold_selection_results BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='return_result' BEGIN SELECT RAISE(ABORT, 'hold return result'); END;",
    ).unwrap();
    let session = engine.submit_first_message("explicit-selection", config(
        agent.clone(), definitions, json!(["chosen", "alternative"]),
    )).await;
    let mut turn = parent_peer.next().await;
    for (call, name, choice, detail) in [
        ("missing", "auto", None, "model: required for automatic subagent dispatch; choose from: "),
        ("unknown-level", "auto", Some("chosen:missing"), "model: \\\"chosen\\\" has no level \\\"missing\\\"; choose from: medium, high"),
        ("out-of-scope", "auto", Some("parent:medium"), "model: no subagent model named \\\"parent\\\"; choose from: chosen, alternative"),
        ("override-fixed", "fixed", Some("chosen:medium"), "model: this subagent definition uses a fixed model; omit the model argument"),
        ("override-inherit", "inherit", Some("chosen:medium"), "model: this subagent definition inherits the main agent's model; omit the model argument"),
    ] {
        let mut args = json!({"template":name,"task":CHILD_TASK});
        if let Some(choice) = choice {
            args["model"] = json!(choice);
        }
        turn.dispatch(call, &args);
        turn = parent_peer.next().await;
        assert_result(&turn, call, "invalid_params");
        assert_result(&turn, call, detail);
        let refused = model_tool_result(&turn.request, call);
        if call == "missing" {
            // SA-17: a missing required model lists the usable combinations, never the out-of-scope entry.
            assert!(refused.contains("choose from: chosen:medium, chosen:high, alternative:medium, alternative:high"), "{refused}");
            assert!(!refused.contains("parent"), "an out-of-scope entry is never offered: {refused}");
        }
        if call == "out-of-scope" {
            // SA-17: an unknown name lists the usable names, never the out-of-scope entry.
            assert!(refused.contains("choose from: chosen, alternative"), "{refused}");
            assert!(!refused.contains("parent:"), "an out-of-scope entry is never offered: {refused}");
        }
        assert!(engine.journal(&session, &child_agent_id_for(&session, call).unwrap()).is_empty());
    }
    let cases = [
        ("auto", Some("chosen:medium"), "automatic", "chosen", "medium", 48000),
        ("fixed", None, "fixed", "chosen", "high", 48000),
        ("inherit", None, "inheritFixed", "parent", "high", 55000),
        ("legacy", Some("chosen:medium"), "", "chosen", "medium", 48000),
    ];
    for (name, choice, mode, model, level, window) in cases {
        let mut args = json!({"template":name,"task":format!("initial {name}")});
        if let Some(choice) = choice {
            args["model"] = json!(choice);
        }
        turn.dispatch(name, &args);
        turn = parent_peer.next().await;
        assert_result(&turn, name, "dispatched");
        let child = child_agent_id_for(&session, name).unwrap();
        let raw: String = engine.db.query_row(
            "SELECT content FROM delivery_outbox WHERE session_id=?1 AND target_agent=?2 AND kind='create_subagent'",
            params![session, child], |row| row.get(0),
        ).unwrap();
        let raw: Value = serde_json::from_str(&raw).unwrap();
        let initial = &raw["data"]["dispatch"]["config"];
        assert_eq!(initial["model_selection"].as_str(), (!mode.is_empty()).then_some(mode));
        assert_eq!(initial["model"]["id"], model);
        assert_eq!(initial["model"]["thinking_level"], level);
        assert_eq!(initial["context"]["window"], window);
    }
    turn.finish("Initial tasks dispatched");
    let changed_agent = json!({"model_policy":{"model_id":"replacement"},"tools":[TOOL,SEND]});
    let changed = config(changed_agent, json!([
        {"name":"auto","description":"Now fixed","model_policy":{"model_id":"chosen"}},
        {"name":"fixed","description":"Now automatic","model_policy":"automatic"},
        {"name":"legacy","description":"Now fixed","model_policy":{"model_id":"chosen"}},
        {"name":"new-inherit","description":"New inherited fixture","model_policy":"inheritFixed"},
        {"name":"empty","description":"Empty scope fixture","model_policy":"automatic"},
    ]), json!(["alternative"]));
    resume::submit(&engine, &session, "after-edit", "Use the existing instances", &changed).await;
    let mut turn = parent_peer.next().await;
    for (name, rule) in [("fixed", "uses a fixed model"), ("inherit", "inherits the main agent's model")] {
        let call = format!("while-dispatched-{name}");
        let child = child_agent_id_for(&session, name).unwrap();
        turn.tool(&call, SEND, &json!({"agent_id":child,"task_title":call,"task":call,"model":"alternative:high"}));
        turn = parent_peer.next().await;
        assert_result(&turn, &call, "invalid_params");
        assert_result(&turn, &call, &format!("model: this subagent {rule}; omit the model argument"));
    }
    turn.dispatch("new-inherit", &json!({"template":"new-inherit","task":"New inherited task"}));
    let turn = parent_peer.next().await;
    assert_result(&turn, "new-inherit", "dispatched");
    turn.finish("Follow-ups sent before first intake");
    let mut empty = changed.clone();
    empty["subagent_model_ids"] = json!([]);
    resume::submit(&engine, &session, "empty-scope", "Try automatic dispatch", &empty).await;
    let turn = parent_peer.next().await;
    turn.dispatch("empty-scope-call", &json!({"template":"empty","task":CHILD_TASK,"model":"alternative:high"}));
    let turn = parent_peer.next().await;
    assert_result(&turn, "empty-scope-call", "invalid_params");
    assert_result(&turn, "empty-scope-call", "empty");
    turn.finish("Empty scope observed");
    eventually("parent's third run ended", || {
        (engine.journal(&session, MAIN).iter().filter(|fact| fact.kind == "run.ended").count() == 3).then_some(())
    }).await;

    engine = engine.restart().await;
    probe.execute_batch(HOLD_CHILD_START).unwrap();
    probe.execute_batch("DROP TRIGGER fixture_hold_model_selection;").unwrap();
    let fixed = child_agent_id_for(&session, "fixed").unwrap();
    assert_eq!(eventually("initial child inbox config available before its first read", || {
        engine.db.query_row(
            "SELECT json_extract(i.config, '$.model_selection') FROM inbox i JOIN view_agent a
             ON a.session_id=i.session_id AND a.agent_id=i.agent_id
             WHERE i.session_id=?1 AND i.agent_id=?2 AND a.config IS NULL",
            params![session, fixed], |row| row.get::<_, String>(0),
        ).optional().unwrap()
    }).await, "fixed");
    resume::submit(&engine, &session, "after-restart", "Try a follow-up before the child reads", &changed).await;
    let turn = parent_peer.next().await;
    turn.tool("inbox-fixed", SEND, &json!({
        "agent_id":fixed,"task_title":"Reject override","task":"Do not enqueue this","model":"alternative:high",
    }));
    let turn = parent_peer.next().await;
    assert_result(&turn, "inbox-fixed", "model: this subagent uses a fixed model; omit the model argument");
    turn.finish("Inbox selection verified");

    probe.execute_batch(RELEASE_CHILD_START).unwrap();
    let mut inherited_models = Vec::new();
    for _ in 0..2 {
        let inherited = parent_peer.next().await;
        let model = inherited.request["model"].as_str().unwrap();
        assert_eq!(inherited.request["reasoning"]["effort"], if model == "parent" { "high" } else { "medium" });
        inherited_models.push(model.to_owned());
        inherited.finish(CHILD_RESULT);
    }
    inherited_models.sort();
    assert_eq!(inherited_models, ["parent", "replacement"]);
    for _ in 0..3 {
        child_peer.next().await.finish(CHILD_RESULT);
    }
    for name in ["auto", "fixed", "inherit", "legacy", "new-inherit"] {
        let child = child_agent_id_for(&session, name).unwrap();
        eventually("child finished initial task", || {
            engine.journal(&session, &child).into_iter().find(|fact| fact.kind == "run.ended")
        }).await;
    }
    resume::submit(&engine, &session, "after-intake", "Follow the rules frozen at first dispatch", &changed).await;
    let mut turn = parent_peer.next().await;
    for (name, choice, expected) in [
        ("auto", Some("alternative:high"), "sent"),
        ("fixed", Some("alternative:high"), "model: this subagent uses a fixed model; omit the model argument"),
        ("inherit", Some("alternative:high"), "model: this subagent inherits the main agent's model; omit the model argument"),
        ("legacy", Some("alternative:high"), "sent"),
        ("fixed", None, "sent"),
        ("inherit", None, "sent"),
    ] {
        let call = format!("after-intake-{name}-{}", choice.is_some());
        let child = child_agent_id_for(&session, name).unwrap();
        let mut args = json!({"agent_id":child,"task_title":call,"task":call});
        if let Some(choice) = choice {
            args["model"] = json!(choice);
        }
        turn.tool(&call, SEND, &args);
        turn = parent_peer.next().await;
        assert_result(&turn, &call, expected);
    }
    turn.finish("Follow-ups sent");
    let inherited = parent_peer.next().await;
    assert_eq!(inherited.request["model"], "parent");
    assert_eq!(inherited.request["reasoning"]["effort"], "high");
    inherited.finish(CHILD_RESULT);
    for _ in 0..3 {
        child_peer.next().await.finish(CHILD_RESULT);
    }
    for (name, model, level, window) in [
        ("auto", "alternative", "high", 32000),
        ("fixed", "chosen", "high", 48000),
        ("inherit", "parent", "high", 55000),
        ("legacy", "alternative", "high", 32000),
    ] {
        let child = child_agent_id_for(&session, name).unwrap();
        eventually("child finished initial and queued follow-up", || {
            (engine.journal(&session, &child).iter().filter(|fact| fact.kind == "run.ended").count() == 2).then_some(())
        }).await;
        let raw: String = engine.db.query_row(
            "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2",
            params![session, child], |row| row.get(0),
        ).unwrap();
        let effective: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(effective["model"]["id"], model);
        assert_eq!(effective["model"]["thinking_level"], level);
        assert_eq!(effective["context"]["window"], window);
    }
    let auto = child_agent_id_for(&session, "auto").unwrap();
    resume::submit(&engine, &session, "after-restart", "Send without selecting a model", &empty).await;
    let turn = parent_peer.next().await;
    turn.tool("use-current", SEND, &json!({"agent_id":auto,"task_title":"Use current","task":"Third automatic task"}));
    let turn = parent_peer.next().await;
    assert_result(&turn, "use-current", "sent");
    turn.finish("Automatic follow-up sent");
    let followup = child_peer.next().await;
    assert_eq!(followup.request["model"], "alternative");
    assert_eq!(followup.request["reasoning"]["effort"], "high");
    followup.finish(CHILD_RESULT);
    engine.stop().await;
}

// @scenario argument-schema-refusal@8bb49aa4529b5216
// @proves TL-31 BL-03 BL-07
#[tokio::test]
async fn a_schema_refusal_names_the_argument_that_failed() {
    const SEND: &str = "SendSubagentMessage";
    let engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut child_peer = Responses::start().await;
    let parent = with_levels(parent_peer.model("parent", "parent"), 64000);
    let chosen = with_levels(child_peer.model("chosen", "chosen"), 48000);
    let session = engine.submit_first_message("schema-refusal", json!({
        "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL,SEND]},
        "models":[parent,chosen],
        "subagents":[{"name":"worker","description":"Fixture worker","model_policy":"automatic"}],
        "permission":{"preset":"readonly"},
    })).await;
    // A dispatch the model actually produced in development: model, name, title
    // and task were all filled in, and only the template name was left out.
    let no_template = json!({
        "model":"chosen:medium","name":"time-checker-1",
        "task":"Report the fixture result","task_title":"Report the time",
    });
    let mut turn = parent_peer.next().await;
    turn.dispatch("no-template", &no_template);
    turn = parent_peer.next().await;
    let refused = model_tool_result(&turn.request, "no-template");
    assert!(refused.contains("invalid_params"), "{refused}");
    assert!(refused.contains("The arguments do not match the DispatchSubagent schema: $: required: the required properties [\\\"template\\\"]"), "{refused}");
    assert!(refused.contains("The tool was not dispatched."), "{refused}");
    // TL-31: the body names the violation and echoes neither the arguments nor the schema.
    assert!(!refused.contains("time-checker-1") && !refused.contains("Report the time"), "{refused}");
    assert!(!refused.contains("automatic") && !refused.contains("description"), "{refused}");
    assert!(engine.journal(&session, &child_agent_id_for(&session, "no-template").unwrap()).is_empty());
    // The same arguments with the template name added dispatch.
    let mut fixed = no_template.clone();
    fixed["template"] = json!("worker");
    turn.dispatch("with-template", &fixed);
    turn = parent_peer.next().await;
    assert_result(&turn, "with-template", "dispatched");
    let child = child_agent_id_for(&session, "with-template").unwrap();
    turn.finish("Dispatched");
    child_peer.next().await.finish(CHILD_RESULT);
    eventually("child finished its task", || {
        engine.journal(&session, &child).into_iter().find(|fact| fact.kind == "run.ended")
    }).await;
    // A follow-up whose task title is blank is refused the same way, naming the title.
    resume::submit(&engine, &session, "followup", "Send a follow-up task", &json!({
        "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL,SEND]},
        "models":[with_levels(parent_peer.model("parent", "parent"), 64000), chosen],
        "subagents":[{"name":"worker","description":"Fixture worker","model_policy":"automatic"}],
        "permission":{"preset":"readonly"},
    })).await;
    let turn = parent_peer.next().await;
    turn.tool("blank-title", SEND, &json!({
        "agent_id":child,"task_title":" ","task":"Report the time again",
    }));
    let turn = parent_peer.next().await;
    let refused = model_tool_result(&turn.request, "blank-title");
    assert!(refused.contains("invalid_params"), "{refused}");
    assert!(refused.contains("The arguments do not match the SendSubagentMessage schema: $[\\\"task_title\\\"]: pattern: a string matching the declared pattern"), "{refused}");
    assert!(refused.contains("The tool was not dispatched."), "{refused}");
    assert!(!refused.contains("Report the time again"), "{refused}");
    let sent: i64 = engine.db.query_row(
        "SELECT count(*) FROM delivery_outbox WHERE session_id=?1 AND target_agent=?2 AND kind='resume'",
        params![session, child], |row| row.get(0),
    ).unwrap();
    assert_eq!(sent, 0, "a refused follow-up writes no delivery");
    turn.finish("Refusals observed");
    engine.stop().await;
}

// @scenario subagent-directory-model@fb7e58e320d4dc70
// @proves BL-23 CF-23
#[tokio::test]
async fn directory_reports_each_child_effective_model() {
    const LIST: &str = "ListSubagents";
    let mut engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut child_peer = Responses::start().await;
    let parent = with_levels(parent_peer.model("parent", "parent"), 64000);
    let chosen = with_levels(child_peer.model("chosen", "chosen"), 48000);
    let alternative = with_levels(child_peer.model("alternative", "alternative"), 32000);
    let session = engine.submit_first_message("directory-model", json!({
        "agent":{"model_policy":{"model_id":"parent","thinking_level":"high"},"tools":[TOOL,SEND,LIST]},
        "models":[parent,chosen,alternative],
        "subagent_model_ids":["chosen","alternative"],
        "subagents":[
            {"name":"pinned","description":"Fixed fixture","model_policy":{"model_id":"chosen","thinking_level":"high"}},
            {"name":"inherited","description":"Inherited fixture","model_policy":"inheritFixed"},
            {"name":"flexible","description":"Automatic fixture","model_policy":"automatic"},
        ],
        "permission":{"preset":"readonly"},
    })).await;
    let probe = Connection::open(engine._dir.path().join("dispatch.db")).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    // One accepted dispatch stays uncreated: its directory row has no effective model yet.
    probe.execute_batch(
        "CREATE TRIGGER fixture_hold_directory_create BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='create_subagent' AND NEW.content LIKE '%pinned%'
         BEGIN SELECT RAISE(ABORT, 'hold creation'); END;",
    ).unwrap();
    let mut turn = parent_peer.next().await;
    turn.dispatch("pinned", &json!({"template":"pinned","task":CHILD_TASK}));
    turn = parent_peer.next().await;
    assert_result(&turn, "pinned", "dispatched");
    turn.tool("list-uncreated", LIST, &json!({}));
    turn = parent_peer.next().await;
    let uncreated = directory(&turn, "list-uncreated");
    assert_eq!(uncreated["agents"][0]["name"], "pinned");
    assert_eq!(uncreated["agents"][0]["state"], "dispatched");
    assert_eq!(uncreated["agents"][0]["model"], Value::Null);

    probe.execute_batch("DROP TRIGGER fixture_hold_directory_create;").unwrap();
    turn.dispatch("inherited", &json!({"template":"inherited","task":CHILD_TASK}));
    turn = parent_peer.next().await;
    assert_result(&turn, "inherited", "dispatched");
    turn.dispatch("flexible", &json!({"template":"flexible","task":CHILD_TASK,"model":"chosen:medium"}));
    turn = parent_peer.next().await;
    assert_result(&turn, "flexible", "dispatched");
    turn.finish("Initial tasks dispatched");
    // The inherited child shares the parent's endpoint. A completed child can wake
    // the parent before another child has made its first request. Hold all replies
    // until the three initial requests have arrived so that wake cannot enter the sample.
    let mut children = Vec::new();
    let mut served = std::collections::BTreeMap::new();
    for _ in 0..3 {
        let child = tokio::select! {
            turn = parent_peer.next_with_timeout(Duration::from_secs(20)) => turn,
            turn = child_peer.next_with_timeout(Duration::from_secs(20)) => turn,
        };
        let id = child.request["model"].as_str().unwrap().to_owned();
        let effort = child.request["reasoning"]["effort"].as_str().unwrap().to_owned();
        *served.entry((id, effort)).or_insert(0usize) += 1;
        children.push(child);
    }
    for child in children {
        child.finish(CHILD_RESULT);
    }
    assert_eq!(served, [
        (("chosen".to_owned(), "high".to_owned()), 1),
        (("chosen".to_owned(), "medium".to_owned()), 1),
        (("parent".to_owned(), "high".to_owned()), 1),
    ].into_iter().collect());
    for call in ["pinned", "inherited", "flexible"] {
        let child = child_agent_id_for(&session, call).unwrap();
        eventually("child finished its first task", || {
            engine.journal(&session, &child).into_iter().find(|fact| fact.kind == "run.ended")
        }).await;
    }
    turn = parent_peer.next_with_timeout(Duration::from_secs(20)).await;
    turn.tool("list-initial", LIST, &json!({}));
    turn = parent_peer.next().await;
    let initial = directory(&turn, "list-initial");
    let model_of = |page: &Value, name: &str| page["agents"].as_array().unwrap().iter()
        .find(|row| row["name"] == name).unwrap()["model"].clone();
    assert_eq!(initial["agents"].as_array().unwrap().len(), 3);
    assert_eq!(model_of(&initial, "flexible"), json!({"id":"chosen","name":"chosen","thinking_level":"medium"}));
    assert_eq!(model_of(&initial, "inherited"), json!({"id":"parent","name":"parent","thinking_level":"high"}));
    assert_eq!(model_of(&initial, "pinned"), json!({"id":"chosen","name":"chosen","thinking_level":"high"}));
    let serialized = initial.to_string();
    for hidden in ["base_url", "api_key", "$secret", "extra_body", "provider", "max_tokens"] {
        assert!(!serialized.contains(hidden), "{hidden} reached the directory: {serialized}");
    }

    turn.tool("switch", SEND, &json!({"agent_id":child_agent_id_for(&session, "flexible").unwrap(),
        "task_title":"Revisit","task":"Use a stronger model","model":"alternative:high"}));
    turn = parent_peer.next().await;
    assert_result(&turn, "switch", "sent");
    turn.tool("keep", SEND, &json!({"agent_id":child_agent_id_for(&session, "pinned").unwrap(),
        "task_title":"Continue","task":"Keep the fixed model"}));
    turn = parent_peer.next().await;
    assert_result(&turn, "keep", "sent");
    turn.finish("Follow-ups sent");
    let mut served = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let child = child_peer.next_with_timeout(Duration::from_secs(20)).await;
        let id = child.request["model"].as_str().unwrap().to_owned();
        let effort = child.request["reasoning"]["effort"].as_str().unwrap().to_owned();
        *served.entry((id, effort)).or_insert(0usize) += 1;
        child.finish(CHILD_RESULT);
    }
    assert_eq!(served, [
        (("alternative".to_owned(), "high".to_owned()), 1),
        (("chosen".to_owned(), "high".to_owned()), 1),
    ].into_iter().collect());
    for name in ["flexible", "pinned"] {
        let child = child_agent_id_for(&session, name).unwrap();
        eventually("child finished its follow-up", || {
            (engine.journal(&session, &child).into_iter().filter(|fact| fact.kind == "run.ended").count() == 2).then_some(())
        }).await;
    }
    turn = parent_peer.next_with_timeout(Duration::from_secs(20)).await;
    turn.tool("list-switched", LIST, &json!({}));
    turn = parent_peer.next().await;
    let switched = directory(&turn, "list-switched");
    assert_eq!(model_of(&switched, "flexible"), json!({"id":"alternative","name":"alternative","thinking_level":"high"}));
    assert_eq!(model_of(&switched, "pinned"), json!({"id":"chosen","name":"chosen","thinking_level":"high"}));
    assert_eq!(model_of(&switched, "inherited"), json!({"id":"parent","name":"parent","thinking_level":"high"}));
    turn.finish("Directory models verified");
    engine.stop().await;
}

fn directory(turn: &Turn, call: &str) -> Value {
    let output = model_tool_result(&turn.request, call);
    serde_json::from_str(output.strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body)).unwrap()
        .strip_suffix("</tool-result>").unwrap()).unwrap()
}
