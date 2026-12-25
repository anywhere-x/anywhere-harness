use super::*;

#[cfg(target_os = "macos")]
#[path = "resume/macos.rs"]
mod macos;
use std::time::Instant;

const SEND: &str = "SendSubagentMessage";

fn result(turn: &Turn, id: &str) -> Value {
    let output = model_tool_result(&turn.request, id);
    let body = output.strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body)).unwrap().strip_suffix("</tool-result>").unwrap();
    serde_json::from_str(body).unwrap_or_else(|_| panic!("expected structured result for {id}: {body}"))
}

pub(super) async fn submit(engine: &Engine, session: &str, request_id: &str, text: &str, config: &Value) {
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session,"request_id":request_id,
                "input":{"kind":"message","text":text},"config":config,
            }),
        )
        .await;
    assert_eq!(receipt, json!({"request_id":request_id,"status":"accepted"}));
}

async fn create_and_submit(engine: &Engine, request_id: &str, config: &Value) -> String {
    let receipt = engine
        .post("/sessions/create", json!({"request_id":request_id,"main_agent_id":MAIN}))
        .await;
    let session = receipt["session_id"].as_str().unwrap().to_owned();
    submit(engine, &session, "initial", PARENT_SEED, config).await;
    session
}

// @scenario subagent-lifecycle@bc620c903c07c223
// @scenario model-identity-roundtrip@d781abe52d367a52
// @scenario agent-device-state@5e5c0b5959cb82cf
// @scenario subagent-final-followup-runs@cab17912f72f3e4f
// @scenario subagent-followup-keeps-model-location@adfc6b3d97e06c0c
// @scenario subagent-send-current-permission@a7d77ddf90aa63e5
// @scenario workspace-device-removal-fallback@32281cf2685bc1ab
#[tokio::test]
// @scenario core-recovery-config@0a83c60bcf8a3021
async fn resume_freezes_parent_configuration_and_only_applies_on_child_intake() {
    let (engine, device_root) = Engine::start_with_local_scope(json!({
        "operations":["file.stat","file.read"], "allow_unsandboxed":true,
    })).await;
    let old_path = device_root.join("old");
    let frozen_path = device_root.join("frozen");
    let later_path = device_root.join("later");
    let parent_only_path = device_root.join("parent-only");
    for (path, marker) in [
        (&old_path, "Original child location"),
        (&frozen_path, "Frozen fallback location"),
        (&later_path, "Later parent location"),
        (&parent_only_path, "Current parent location"),
    ] {
        fs::create_dir(path).unwrap();
        fs::write(path.join("marker.txt"), marker).unwrap();
    }
    let mut model = Responses::start().await;
    let mut old_endpoint = Responses::start().await;
    let new_endpoint = Responses::start().await;
    let later_endpoint = Responses::start().await;
    let mut old_model = old_endpoint.model("first", "child-first");
    old_model["max_tokens"] = json!(1337);
    old_model["temperature"] = json!(0.2);
    let new_model = new_endpoint.model("second", "child-second");
    let later_model = later_endpoint.model("third", "child-third");
    let parent_model = model.model("parent", "parent");
    let config = |device: &str, workspace: &str, path: &std::path::Path, variant: &str, child_model: Value| json!({
        "agent":{"model_policy":{"model_id":parent_model["id"]},"tools":[TOOL, SEND]},
        "models":[parent_model,child_model],
        "permission":{"preset":"workspace_default"},
        "subagents":[{"name":"helper","description":"Fixture helper","model_policy":{"model_id":child_model["id"]},"tools":["Read"],
                      "permission":{"preset":"readonly_deny","name":variant}}],
        "devices":{"list":[{"id":device,"type":"local","root":device_root}]},
        "workspaces":{"active":workspace,"list":[{"id":workspace,"device":device,"path":path}]},
    });
    let before = config("old-device", "old", &old_path, "first", old_model.clone());
    let at_send = config("new-device", "new", &frozen_path, "second", new_model.clone());
    let after_send = config("later-device", "later", &later_path, "third", later_model);
    let session = create_and_submit(&engine, "resume-tool", &before).await;

    let parent = model.next().await;
    assert!(tools(&parent.request).iter().any(|tool| tool["name"] == SEND),
        "model must receive the follow-up tool declaration");
    parent.dispatch(CALL, &json!({"template":"helper","task_title":"Initial","task":"First child task"}));

    let first_parent = model.next().await;
    let dispatched = result(&first_parent, CALL);
    let child_id = dispatched["agent_id"].as_str().unwrap();
    first_parent.finish("Initial delegation done");
    let child = old_endpoint.next().await;
    assert_eq!(child.request["model"], "child-first");
    assert_eq!(child.request["max_output_tokens"], 1337);
    assert!(tools(&child.request).iter().all(|tool| tool["name"] != SEND));

    submit(&engine, &session, "followup", "Send another task", &at_send).await;
    let parent = model.next().await;
    assert_eq!(parent.request["model"], "parent");
    parent.tool("invalid-title", SEND, &json!({"agent_id":child_id,"task_title":"  ","task":"Ignored"}));
    let parent = model.next().await;
    assert!(model_tool_result(&parent.request, "invalid-title").contains("invalid_params"));
    parent.tool("send-next", SEND, &json!({"agent_id":child_id,"task_title":"  Follow-up  ","task":FOLLOW_UP}));
    let parent = model.next().await;
    assert_eq!(result(&parent, "send-next"),
        json!({"status":"sent"}));

    let queued = eventually("durable child follow-up while its model call is open", || {
        let raw: Option<String> = engine.db.query_row(
            "SELECT json_object('kind',kind,'title',title,'body',body,'wake',wake,
                    'config',json(config),'metadata',json(metadata),'origin',json(origin),'request_id',request_id)
             FROM inbox WHERE session_id=?1 AND agent_id=?2 AND body=?3",
            params![session, child_id, FOLLOW_UP], |row| row.get(0),
        ).optional().unwrap();
        raw.map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
    }).await;
    assert_eq!(queued["kind"], "user_message");
    assert_eq!(queued["title"], "  Follow-up  ");
    assert_eq!(queued["wake"], 1);
    assert_eq!(queued["origin"]["agent_id"], MAIN);
    assert_eq!(queued["metadata"], json!({"permission_policy":"custom",
        "permission_fragment":{"preset":"readonly_deny","name":"second"}}));
    assert_eq!(queued["config"]["workspace_fallback"]["workspaces"]["active"], "new");
    assert_eq!(queued["config"]["workspace_fallback"]["state"]["list"][0]["cwd"], json!(frozen_path));
    assert!(queued["config"]["changed"].get("model").is_none());
    assert!(queued["config"]["changed"].get("workspaces").is_none());
    for field in ["model", "workspaces"] {
        assert!(!queued["config"]["removed"].as_array().unwrap().iter().any(|key| key == field));
    }
    let current = || engine.db.query_row(
        "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        [&session, child_id], |row| row.get::<_, String>(0),
    ).map(|raw| serde_json::from_str::<Value>(&raw).unwrap()).unwrap();
    assert_eq!(current()["model"]["id"], "first");
    assert_eq!(current()["permission"]["name"], "first");
    assert_eq!(current()["workspaces"]["active"], "old");
    let parent_rows = engine.journal(&session, MAIN);
    let sent = parent_rows.iter().find(|row| row.kind == "tool.dispatched" && row.content["call_id"] == "send-next").unwrap();
    assert!(sent.delivery_digest.is_some());
    assert!(!parent_rows.iter().any(|row| matches!(row.kind.as_str(), "tool.dispatched" | "approval.started") && row.content["call_id"] == "invalid-title"));

    submit(&engine, &session, "after-send", "Parent moves again", &after_send).await;
    parent.finish("Sent the follow-up");
    let moved_parent = model.next().await;
    assert_eq!(moved_parent.request["model"], "parent");
    let parent_location: String = engine.db.query_row(
        "SELECT json_extract(config,'$.workspaces.active') FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, MAIN], |row| row.get(0),
    ).unwrap();
    assert_eq!(parent_location, "later");
    moved_parent.finish("Moved again");
    child.finish("First task done");
    let next_child = old_endpoint.next().await;
    assert_eq!(next_child.request["model"], "child-first");
    assert_eq!(next_child.request["max_output_tokens"], 1337);
    assert_eq!(next_child.request["temperature"], 0.2);
    assert!(next_child.request["input"].to_string().contains(FOLLOW_UP));
    assert!(next_child.request["input"].to_string().contains("Workspace Fallback Applied"));
    let effective = current();
    assert_eq!(effective["model"]["id"], old_model["id"]);
    assert_eq!(effective["permission"]["preset"], "readonly_deny");
    assert_eq!(effective["permission"]["name"], "second");
    assert_eq!(effective["workspaces"]["active"], "new");
    assert_eq!(effective["workspaces"]["list"].as_array().unwrap().len(), 1);
    let inputs = engine.journal(&session, child_id);
    let received = inputs.iter().find(|row| row.kind == "input.received"
        && row.content["request_id"] == queued["request_id"]).unwrap();
    assert_eq!(received.content["config"]["workspace_fallback_result"]["reason"], "device_removed");
    assert!(received.content["config"]["changed"].get("model").is_none());

    // The parent moves to another workspace on the same device and changes
    // models. The child's current device is still available to both sends.
    for index in 0..2 {
        let mut config = config("new-device", "parent-only", &parent_only_path, "no-selection", new_model.clone());
        config["subagents"][0].as_object_mut().unwrap().remove("model_policy");
        config["agent"]["model_policy"]["model_id"] = json!("different-parent-id");
        config["models"][0]["id"] = json!("different-parent-id");
        config["models"][0]["name"] = json!("different-parent-name");
        let request_id = format!("no-selection-{index}");
        submit(&engine, &session, &request_id, &request_id, &config).await;
        let turn = loop {
            let turn = model.next().await;
            if turn.request["model"] == "different-parent-name" {
                break turn;
            }
            assert_eq!(turn.request["model"], "parent");
            assert!(turn.request["input"].to_string().contains("First task done"));
            turn.finish("Read the old child run's return");
        };
        turn.tool(&request_id, SEND, &json!({"agent_id":child_id,"task_title":"Keep model","task":request_id}));
        let turn = model.next().await;
        assert_eq!(result(&turn, &request_id), json!({"status":"sent"}));
        turn.finish("Sent without model selection");
    }
    eventually("both no-selection sends are durably queued", || {
        let count: i64 = engine.db.query_row(
            "SELECT count(*) FROM inbox WHERE session_id=?1 AND agent_id=?2 AND title='Keep model'",
            params![session, child_id], |row| row.get(0),
        ).unwrap();
        (count == 2).then_some(())
    }).await;
    next_child.finish("Follow-up completed");
    let next_child = old_endpoint.next().await;
    assert_eq!(next_child.request["model"], "child-first");
    for task in ["no-selection-0", "no-selection-1"] {
        assert!(next_child.request["input"].to_string().contains(task));
    }
    assert_eq!(current()["model"]["id"], old_model["id"]);
    assert_eq!(current()["workspaces"], effective["workspaces"]);
    use anywhere_engine_store::store::workspace::WorkspaceState;
    let state = |config: &Value| WorkspaceState::from_config(config.as_object().unwrap()).unwrap();
    assert_eq!(state(&current()), state(&effective));
    assert_eq!(
        current()["workspaces"]["list"][0]["path"],
        json!(frozen_path)
    );
    let parent = engine.post(
        "/sessions/timeline/read",
        json!({"session_id":session,"agent_id":MAIN}),
    ).await;
    assert_eq!(parent["snapshot"]["agents"][0]["workspace"]["id"], "parent-only");
    let followups = engine.journal(&session, child_id);
    assert_eq!(followups.iter().filter(|fact| {
        fact.kind == "input.received" && fact.content["source"] == "environment"
            && fact.content["messages"].as_array().is_some_and(|messages| {
                messages.iter().any(|message| message["title"] == "Workspace Fallback Applied")
            })
    }).count(), 1, "the fallback is committed as one environment reminder");
    let followups = followups.iter().filter(|fact| fact.kind == "input.received"
        && fact.content["title"] == "Keep model").collect::<Vec<_>>();
    assert_eq!(followups.len(), 2);
    for input in followups {
        assert!(input.content["config"]["changed"].get("model").is_none());
        assert!(input.content["config"]["changed"].get("workspaces").is_none());
        assert!(input.content["config"].get("workspace_fallback_result").is_none());
    }
    next_child.tool("read-retained-location", "Read", &json!({"path":"marker.txt"}));
    let next_child = old_endpoint.next().await;
    assert!(
        model_tool_result(&next_child.request, "read-retained-location").contains("Frozen fallback location"),
        "the child reads from its own retained location"
    );
    next_child.finish("Kept the current model and location");
    let blockers = || engine.db.query_row(
        "SELECT (SELECT count(*) FROM view_agent WHERE session_id=?1 AND status<>'idle'),
                (SELECT count(*) FROM inbox WHERE session_id=?1),
                (SELECT count(*) FROM delivery_outbox WHERE session_id=?1),
                (SELECT count(*) FROM lease WHERE session_id=?1 AND expires_at>unixepoch('subsec'))",
        [&session], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?,
                             row.get::<_, i64>(2)?, row.get::<_, i64>(3)?)),
    ).unwrap();
    timeout(BUDGET, async {
        loop {
            if blockers() == (0, 0, 0, 0) {
                break;
            }
            tokio::select! {
                turn = model.next() => turn.finish("Read the child result"),
                _ = sleep(Duration::from_millis(10)) => {}
            }
        }
    }).await.unwrap_or_else(|_| panic!("archive blockers (agents, inbox, deliveries, leases): {:?}", blockers()));
    let archived = engine.post("/sessions/archive", json!({
        "session_id":session,"request_id":"archive-retained-workspace",
    })).await;
    assert_eq!(archived["status"], "archived");
    let restored = engine.post("/sessions/restore", json!({
        "session_id":session,"request_id":"restore-retained-workspace",
    })).await;
    assert_eq!(restored["status"], "restored");
    assert_eq!(state(&current()), state(&effective));
    assert_eq!(current()["model"], effective["model"]);
    let parent = engine.post(
        "/sessions/timeline/read",
        json!({"session_id":session,"agent_id":MAIN}),
    ).await;
    assert_eq!(parent["snapshot"]["agents"][0]["workspace"]["id"], "parent-only");
    engine.stop().await;
}

// @scenario subagent-markdown-inheritance@ef8c72e888980428
#[tokio::test]
async fn resume_keeps_the_explicit_dispatch_model_until_the_child_reads_a_new_selection() {
    let engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut initial_peer = Responses::start().await;
    let mut replacement_peer = Responses::start().await;
    let model = |peer: &Responses, id, name, effort, window| {
        let mut model = peer.model(id, name);
        model["context_window_tokens"] = json!(window);
        model["thinking_levels"] = json!([{"id":effort,"extra_body":{"reasoning":{"effort":effort}}}]);
        model
    };
    let parent = model(&parent_peer, "original-parent", "original-parent-wire", "medium", 128000);
    let updated_parent = model(&parent_peer, "updated-parent", "updated-parent-wire", "medium", 96000);
    let initial = model(&initial_peer, "initial-child", "initial-child-wire", "high", 32000);
    let replacement = model(&replacement_peer, "replacement-child", "replacement-child-wire", "low", 64000);
    let config = |parent: &Value, child: &Value, label: &str| json!({
        "agent":{"model_policy":{"model_id":parent["id"],"thinking_level":"medium"},"tools":[TOOL,SEND]},
        "models":[parent,child],
        "subagents":[{"name":"helper","description":label,"model_policy":"automatic"}],
        "permission":{"preset":"readonly"},
    });
    let session = create_and_submit(&engine, "resume-sequential-selection", &config(&parent, &initial, "Original helper")).await;
    parent_peer.next().await.dispatch(CALL, &json!({
        "template":"helper","task":"Inspect the original fixture","model":"initial-child:high"
    }));
    let parent = parent_peer.next().await;
    let dispatched = result(&parent, CALL);
    let child = dispatched["agent_id"].as_str().unwrap();
    let first = initial_peer.next().await;
    assert_eq!(first.request["model"], "initial-child-wire");
    assert_eq!(first.request["reasoning"]["effort"], "high");

    submit(&engine, &session, "change-parent-and-definition", "Use the updated helper definition",
        &config(&updated_parent, &replacement, "Updated helper")).await;
    parent.finish("Dispatched the original task");
    let parent = parent_peer.next().await;
    assert_eq!(parent.request["model"], "updated-parent-wire");
    parent.tool("keep-choice", SEND, &json!({
        "agent_id":child,"task_title":"Keep choice","task":"Keep the original explicit choice"
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "keep-choice"), json!({"status":"sent"}));
    first.finish("Original task complete");
    let kept = initial_peer.next().await;
    assert_eq!(kept.request["model"], "initial-child-wire");
    assert_eq!(kept.request["reasoning"]["effort"], "high");
    assert!(kept.request["input"].to_string().contains("Keep the original explicit choice"));
    let effective_window = || engine.db.query_row(
        "SELECT json_extract(config, '$.context.window') FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, child], |row| row.get::<_, i64>(0),
    ).unwrap();
    assert_eq!(effective_window(), 32000);

    parent.tool("replace-choice", SEND, &json!({
        "agent_id":child,"task_title":"Replace choice","task":"Use the replacement explicit choice",
        "model":"replacement-child:low"
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "replace-choice"), json!({"status":"sent"}));
    assert_eq!(effective_window(), 32000);
    kept.finish("Task with the retained choice complete");
    let changed = replacement_peer.next().await;
    assert_eq!(changed.request["model"], "replacement-child-wire");
    assert_eq!(changed.request["reasoning"]["effort"], "low");
    assert!(changed.request["input"].to_string().contains("Use the replacement explicit choice"));
    assert_eq!(effective_window(), 64000);
    changed.finish("Task with the replacement choice complete");
    parent.finish("Sent both follow-ups");
    engine.stop().await;
}

#[tokio::test]
// @scenario p1-agent-observation@c1fb44534ff36b35
async fn restored_session_resets_the_paging_and_stream_positions_of_all_three_agents() {
    let engine = Engine::start().await;
    let mut parent = Responses::start().await;
    let mut left = Responses::start().await;
    let mut right = Responses::start().await;
    let config = json!({
        "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL,SEND]},
        "models":[parent.model("parent", "parent"), left.model("left", "left"), right.model("right", "right")],
        "subagents":[
            {"name":"left","description":"Left observation fixture","model_policy":{"model_id":"left"}},
            {"name":"right","description":"Right observation fixture","model_policy":{"model_id":"right"}},
        ],
        "permission":{"preset":"workspace_default"},
    });
    let metadata = json!({"label":"Observation fixture"});
    let created = engine.post("/sessions/create", json!({
        "request_id":"restore-observation","main_agent_id":MAIN,"metadata":metadata,
    })).await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    submit(&engine, &session, "initial", PARENT_SEED, &config).await;
    let mut turn = parent.next().await;
    let mut child_ids = Vec::new();
    let mut held_children = Vec::new();
    for (name, child) in [("left", &mut left), ("right", &mut right)] {
        let call = format!("dispatch-{name}");
        turn.dispatch(&call, &json!({"template":name,"task_title":format!("First {name}"),"task":"Start"}));
        turn = parent.next().await;
        let dispatched = result(&turn, &call);
        assert_eq!(dispatched["status"], "dispatched");
        let child_id = dispatched["agent_id"].as_str().unwrap().to_owned();
        let held = child.next().await;
        let call = format!("follow-up-{name}");
        turn.tool(&call, SEND, &json!({"agent_id":child_id,"task_title":format!("Next {name}"),"task":"Continue"}));
        turn = parent.next().await;
        assert_eq!(result(&turn, &call), json!({"status":"sent"}));
        held_children.push((name, child, held));
        child_ids.push(child_id);
    }
    // Keep the parent at its final model call while both sets of results arrive.
    for (name, child, held) in held_children {
        held.finish(&format!("First {name} result"));
        child.next().await.finish(&format!("Next {name} result"));
    }
    eventually("the four child results in the parent inbox", || {
        let count: i64 = engine.db.query_row(
            "SELECT count(*) FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='subagent_result'",
            params![session, MAIN], |row| row.get(0),
        ).unwrap();
        (count == 4).then_some(())
    }).await;
    turn.finish("Parent dispatch complete");
    parent.next().await.finish("Parent read the results");
    eventually("both completed Runs for every agent", || {
        std::iter::once(MAIN).chain(child_ids.iter().map(String::as_str)).all(|agent| {
            engine.journal(&session, agent).iter().filter(|row| {
                row.kind == "run.ended" && row.content["outcome"] == "completed"
            }).count() == 2
        }).then_some(())
    }).await;

    let timeline = "/sessions/timeline/read";
    let mut targets = Vec::new();
    for agent in std::iter::once(MAIN).chain(child_ids.iter().map(String::as_str)) {
        let opening = engine.post(timeline, json!({"session_id":session,"agent_id":agent,"limit":1})).await;
        assert!(opening["before"].is_string());
        assert!(opening["observation_cursor"].is_string());
        let history = engine.post(timeline, json!({
            "session_id":session,"agent_id":agent,"limit":1,"before":opening["before"],
        })).await;
        assert!(history["before"].is_null());
        assert_ne!(completed_observation_run(&opening, agent), completed_observation_run(&history, agent));
        targets.push((agent, opening, history));
    }
    for (path, request_id, state) in [
        ("/sessions/archive", "archive-observation", "archived"),
        ("/sessions/restore", "restore-observation", "restored"),
    ] {
        assert_eq!(engine.post(path, json!({"session_id":session,"request_id":request_id})).await["status"], state);
    }

    for (agent, before, history) in targets {
        let reset = json!({"reason":"history_changed"});
        let stale_page = engine.post(timeline, json!({
            "session_id":session,"agent_id":agent,"limit":1,"before":before["before"],
        })).await;
        assert_eq!(stale_page, json!({"reset":reset}));
        let mut stale = session_events::SessionEvents::subscribe_request(
            &engine.client, &engine.url, &engine.token,
            json!({"session_id":session,"agent_id":agent,"observation_cursor":before["observation_cursor"]}), BUDGET,
        ).await;
        assert_eq!(stale.until(|event, _| event == "reset").await, (None, reset));
        assert!(timeout(BUDGET, stale.response.chunk()).await.unwrap().unwrap().is_none());

        let reopened = engine.post(timeline, json!({"session_id":session,"agent_id":agent,"limit":1})).await;
        assert_eq!(reopened["snapshot"]["agent_id"], agent);
        assert!(reopened["before"].is_string());
        assert_ne!(reopened["before"], before["before"]);
        assert_ne!(reopened["observation_cursor"], before["observation_cursor"]);
        assert_eq!(completed_observation_run(&reopened, agent), completed_observation_run(&before, agent));
        let restored_history = engine.post(timeline, json!({
            "session_id":session,"agent_id":agent,"limit":1,"before":reopened["before"],
        })).await;
        assert!(restored_history["before"].is_null());
        assert_eq!(completed_observation_run(&restored_history, agent), completed_observation_run(&history, agent));
        let mut current = session_events::SessionEvents::subscribe_request(
            &engine.client, &engine.url, &engine.token,
            json!({"session_id":session,"agent_id":agent,"observation_cursor":reopened["observation_cursor"]}), BUDGET,
        ).await;
        assert_eq!(current.until(|event, _| event == "live_snapshot").await, (None, json!({"items":[]})));
    }

    let left_agent = &child_ids[0];
    let right_agent = &child_ids[1];
    submit(&engine, &session, "active-child-fixture", "Resume the left agent", &config).await;
    parent.next().await.tool("observe-active-child", SEND, &json!({
        "agent_id":left_agent,"task_title":"Held left run","task":"Keep the response open",
    }));
    let next = parent.next().await;
    assert_eq!(result(&next, "observe-active-child"), json!({"status":"sent"}));
    let held = left.next().await;
    next.finish("Left agent resumed");
    eventually("the parent finishes while the child still has an open model call", || {
        (engine.journal(&session, MAIN).iter().filter(|row| row.kind == "run.ended").count() == 3).then_some(())
    }).await;

    let main = engine.post(timeline, json!({"session_id":session})).await;
    assert_eq!(main, engine.post(timeline, json!({"session_id":session,"agent_id":MAIN})).await);
    let child = engine.post(timeline, json!({"session_id":session,"agent_id":left_agent})).await;
    let sibling = engine.post(timeline, json!({"session_id":session,"agent_id":right_agent})).await;
    for (page, agent, activity) in [(&main, MAIN, "idle"), (&child, left_agent.as_str(), "running"),
        (&sibling, right_agent.as_str(), "idle")] {
        let snapshot = &page["snapshot"];
        assert_eq!(snapshot["main_agent_id"], MAIN);
        assert_eq!(snapshot["agent_id"], agent);
        assert_eq!(snapshot["activity"], activity);
        assert_eq!(snapshot["metadata"], metadata);
    }
    assert_eq!(child["snapshot"]["agents"][0]["last_title"], "Held left run");
    assert_eq!(sibling["snapshot"]["agents"][0]["last_title"], "Next right");
    let status = engine.post("/sessions/status/read", json!({"session_ids":[session]})).await;
    assert_eq!(status["items"][0]["session_id"], session);
    assert_eq!(status["items"][0]["activity"], "running");

    let (run_id, model_calls_before): (String, i64) = engine.db.query_row(
        "SELECT a.run_id, (SELECT count(*) FROM journal AS j WHERE j.product_id = a.product_id
            AND j.session_id = a.session_id AND j.agent_id = a.agent_id AND j.run_id = a.run_id AND j.type = 'model.call')
         FROM view_agent AS a WHERE a.product_id=?1 AND a.session_id=?2 AND a.agent_id=?3",
        params![PRODUCT, session, left_agent], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(model_calls_before, 0);
    assert_eq!(child["snapshot"]["agents"][0]["run_id"], run_id);
    let mut live = session_events::SessionEvents::subscribe_request(
        &engine.client, &engine.url, &engine.token,
        json!({"session_id":session,"agent_id":left_agent,"observation_cursor":child["observation_cursor"]}), BUDGET,
    ).await;
    let (cursor, initial_live) = live.until(|kind, _| kind == "live_snapshot").await;
    assert!(cursor.is_none());
    let [attempt] = initial_live["items"].as_array().unwrap().as_slice()
        else { panic!("expected the held model attempt: {initial_live}") };
    assert_eq!(attempt["kind"], "model_attempt");
    assert_eq!(attempt["agent_id"], *left_agent);
    assert_eq!(attempt["run_id"], run_id);
    const PREVIEW: &str = "Live from the left agent";
    held.reply.send(event("response.output_text.delta", json!({"delta":PREVIEW}))).await.unwrap();
    let (cursor, preview) = live.until(|kind, data| {
        kind == "live" && data["op"]["put"]["item"]["kind"] == "assistant_text"
    }).await;
    assert!(cursor.is_none());
    let item = &preview["op"]["put"]["item"];
    assert_eq!(item["agent_id"], *left_agent);
    assert_eq!(item["run_id"], run_id);
    assert_eq!(item["text"], PREVIEW);
    let committed: bool = engine.db.query_row(
        "SELECT EXISTS(SELECT 1 FROM journal WHERE product_id=?1 AND session_id=?2
            AND agent_id=?3 AND run_id=?4 AND type IN ('model.call', 'run.ended'))",
        params![PRODUCT, session, left_agent, run_id], |row| row.get(0),
    ).unwrap();
    assert!(!committed, "the preview must arrive before the model response commits");
    held.respond(String::new());
    parent.next().await.finish("Parent received the held child's result");
    eventually("the latest child Run commits", || {
        engine.journal(&session, left_agent).iter().any(|row| {
            row.kind == "model.call" && row.content["message"]["content"] == PREVIEW
        }).then_some(())
    }).await;
    engine.stop().await;
}

fn completed_observation_run<'a>(page: &'a Value, agent: &str) -> &'a str {
    let mut runs = page["items"].as_array().unwrap().iter().filter(|item| item["kind"] == "run");
    let run = runs.next().expect("expected a Run on the page");
    assert!(runs.next().is_none(), "expected one Run on the page");
    assert_eq!(run["agent_id"], agent);
    assert_eq!(run["outcome"], "completed");
    run["run_id"].as_str().unwrap()
}

// @scenario subagent-removed-definition-resources@c262d2e8643739eb
// @scenario agent-tool-selection@eb7a4efa554259e8
// @proves TL-37 TL-38
#[tokio::test]
async fn resume_refreshes_mcp_services_from_the_parent_at_send_time() {
    let engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut child_peer = Responses::start().await;
    let parent_model = parent_peer.model("parent", "parent");
    let child_model = child_peer.model("child", "child");
    let service = |name| json!([{
        "name":name,"transport":"http","url":"http://127.0.0.1:1/mcp",
        "tools":(["lookup", "ask", "other"].map(|name| json!({
            "name":name,"description":"Fixture tool","inputSchema":{"type":"object"},
            "annotations":{"readOnlyHint":true},
        }))),
    }]);
    let first = service("first");
    let replacement = service("replacement");
    // TL-38: the child selects only the "first" service; per-tool MCP exclusion no longer exists.
    let mut definition = json!({"name":"helper","description":"Fixture helper",
        "model_policy":{"model_id":"child"},"mcps":["first"]});
    let mut original = json!({
        "agent":{"model_policy":{"model_id":"parent"},"tools":["!Bash"]},
        "models":[parent_model,child_model],
        "permission":{"preset":"workspace_default"},
        "subagents":[definition.clone()],
        "mcps":first,
    });
    let session = create_and_submit(&engine, "resume-mcp-services", &original).await;
    let has_tool = |turn: &Turn, name: &str| tools(&turn.request).iter().any(|tool| tool["name"] == name);
    let parent = parent_peer.next().await;
    assert!(has_tool(&parent, "first__ask"));
    assert!(has_tool(&parent, "first__other"));
    assert!(has_tool(&parent, "Read"));
    assert!(!has_tool(&parent, "Bash"));
    parent.tool("excluded-bash", "Bash", &json!({"command":"echo hi"}));
    let parent = parent_peer.next().await;
    parent.dispatch(CALL, &json!({
        "template":"helper","task_title":"Initial","task":"Use the first configuration",
    }));
    let parent = parent_peer.next().await;
    let dispatched = result(&parent, CALL);
    let child_id = dispatched["agent_id"].as_str().unwrap();
    parent.finish("Delegated the task");
    let initial_child = child_peer.next().await;
    assert!(has_tool(&initial_child, "first__lookup"));
    assert!(has_tool(&initial_child, "first__other"));
    assert!(has_tool(&initial_child, "first__ask"));
    assert!(has_tool(&initial_child, "Read"));
    assert!(!has_tool(&initial_child, "Bash"));
    initial_child.tool("excluded-child-bash", "Bash", &json!({"command":"echo hi"}));
    let initial_child = child_peer.next().await;
    for (agent, call) in [(MAIN, "excluded-bash"), (child_id, "excluded-child-bash")] {
        let rows = engine.journal(&session, agent);
        assert!(rows.iter().any(|row| row.kind == "tool.ended" && row.content["call_id"] == call && row.content["outcome"] == "denied"), "{agent}: missing refusal for {call}");
        assert!(!rows.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == call));
    }

    for (agent, visible, hidden) in [(MAIN, "first__other", "Bash"), (child_id, "first__ask", "Bash")] {
        let context = engine.post("/v1/sessions/context", json!({"session_id":session,"agent_id":agent})).await;
        let inventory = context["wire"]["request"]["tools"].as_array().expect("committed context tools");
        assert!(inventory.iter().any(|tool| tool["name"] == visible));
        assert!(!inventory.iter().any(|tool| tool["name"] == hidden));
    }

    let configured_services = |agent: &str| engine.db.query_row(
        "SELECT json_extract(config,'$.mcps') FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, agent], |row| row.get::<_, Option<String>>(0),
    ).unwrap().map(|raw| serde_json::from_str::<Value>(&raw).unwrap());
    let queued_update = |title: &str| {
        engine.db.query_row(
            "SELECT config FROM inbox WHERE session_id=?1 AND agent_id=?2 AND title=?3",
            params![session, child_id, title], |row| row.get::<_, String>(0),
        ).optional().unwrap().map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
    };
    assert_eq!(configured_services(child_id), Some(first.clone()));

    // Removing the definition must still refresh the parent's shared services.
    original["subagents"] = json!([]);
    original["mcps"] = replacement.clone();
    submit(&engine, &session, "replace-mcp", "Replace shared MCP services", &original).await;
    let parent = parent_peer.next().await;
    assert!(has_tool(&parent, "replacement__lookup"));
    assert!(has_tool(&parent, "replacement__ask"));
    assert!(has_tool(&parent, "replacement__other"));
    parent.tool("send-replacement", SEND, &json!({
        "agent_id":child_id,"task_title":"Replacement","task":"Use the replacement service",
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "send-replacement"), json!({"status":"sent"}));
    let frozen = eventually("the replacement delivery is queued", || queued_update("Replacement")).await;
    // TL-38: definition selection ["first"] ∩ parent declaration {replacement} = ∅
    assert_eq!(frozen["changed"]["mcps"], json!([]));
    assert_eq!(configured_services(child_id), Some(first.clone()));
    parent.finish("Queued the replacement");

    original.as_object_mut().unwrap().remove("mcps");
    submit(&engine, &session, "clear-mcp", "Clear shared MCP services", &original).await;
    let parent = parent_peer.next().await;
    assert!(!has_tool(&parent, "replacement__lookup"));
    assert_eq!(configured_services(MAIN), None);
    assert_eq!(queued_update("Replacement"), Some(frozen));
    assert_eq!(configured_services(child_id), Some(first));

    initial_child.finish("Finished using the initial configuration");
    // Definition still selects "first"; the parent now declares only "replacement",
    // so the intersection is empty and the child has no MCP tools.
    let child = child_peer.next().await;
    assert!(!has_tool(&child, "replacement__lookup"));
    assert!(!has_tool(&child, "replacement__ask"));
    assert!(!has_tool(&child, "replacement__other"));
    assert!(!has_tool(&child, "first__lookup"));
    assert!(has_tool(&child, "Read"));
    // The child's effective config holds the intersected (empty) service list.
    assert_eq!(configured_services(child_id), Some(json!([])));
    assert_eq!(configured_services(MAIN), None);

    parent.tool("send-cleared", SEND, &json!({
        "agent_id":child_id,"task_title":"Cleared","task":"Continue with no MCP services",
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "send-cleared"), json!({"status":"sent"}));
    let cleared = eventually("the cleared delivery is queued", || queued_update("Cleared")).await;
    assert!(cleared["changed"].get("mcps").is_none());
    assert!(cleared["removed"].as_array().unwrap().iter().any(|key| key == "mcps"));
    assert_eq!(configured_services(child_id), Some(json!([])));
    parent.finish("Queued the clearance");

    child.finish("Finished using the replacement");
    let child = child_peer.next().await;
    assert!(!has_tool(&child, "replacement__lookup"));
    assert!(!has_tool(&child, "first__lookup"));
    assert_eq!(configured_services(child_id), None);
    child.finish("Continued without MCP services");
    eventually("the cleared follow-up reaches a durable final reply", || {
        engine.journal(&session, child_id).iter().any(|row| {
            row.kind == "model.call"
                && row.content["outcome"] == "completed"
                && row.content["message"]["content"] == "Continued without MCP services"
        }).then_some(())
    }).await;
    definition["mcps"] = json!(["replacement"]);
    original["subagents"] = json!([definition]);
    original["mcps"] = service("replacement");
    submit(&engine, &session, "restore-mcp", "Restore the tool source and definition", &original).await;
    let parent_with_restored_config = loop {
        let parent = parent_peer.next().await;
        if has_tool(&parent, "replacement__ask") {
            break parent;
        }
        parent.finish("Acknowledged the child result");
    };
    parent_with_restored_config.tool("send-restored", SEND, &json!({
        "agent_id":child_id,"task_title":"Restored","task":"Use the newly available tools",
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "send-restored"), json!({"status":"sent"}));
    parent.finish("Restored the definition");
    let child = child_peer.next().await;
    let selected: Option<String> = engine.db.query_row(
        "SELECT json_extract(config,'$.mcps') FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, child_id], |row| row.get(0),
    ).unwrap();
    let selected: Value = serde_json::from_str(&selected.unwrap_or_default()).unwrap_or(Value::Null);
    let names: Vec<&str> = selected.as_array().map(|items| items.iter()
        .filter_map(|item| item.get("name").and_then(Value::as_str)).collect()).unwrap_or_default();
    assert!(names.contains(&"replacement"), "{selected}");
    assert!(has_tool(&child, "replacement__ask"), "{:?}", tools(&child.request));
    child.finish("Can ask again");
    engine.stop().await;
}

// @scenario subagent-followup-explicit-model@b290c4328b049690
// @scenario shutdown-handoff@5051a14717f37222
// @proves D-06
#[tokio::test]
// @scenario agent-directory@3ae59b93b955eaac
// @scenario subagent-pending-in-main-chat@1b37d5390906c9db
async fn resume_recovery_closes_the_old_step_then_applies_the_explicit_choice() {
    assert!(approval_recovery_and_child_result(None).await.is_none());
}

async fn approval_recovery_and_child_result(cold_rows: Option<i64>) -> Option<([Value; 4], usize, usize)> {
    const DIRECTORY: &str = "/v1/sessions/processes/directory";
    const UPDATES: &str = "/v1/sessions/processes/directory/updates";
    const TIMELINE: &str = "/sessions/timeline/read";
    let with_process = cold_rows.is_some();
    let pending_tool = if cfg!(windows) { "Read" } else { "Write" };
    let (engine, device) = if with_process {
        Engine::start_with_local_scope(json!({
            "operations":["file.stat","file.read","file.write","exec","process.status","process.log","process.wait"],
            "read_roots":["/"],"write_roots":["/"],"allow_unsandboxed":false,
        })).await
    } else {
        Engine::start_with_local_device().await
    };
    let mut parent_peer = Responses::start().await;
    let mut old_peer = Responses::start().await;
    let mut new_peer = Responses::start().await;
    let parent_model = parent_peer.model("parent-id", "parent");
    let mut old = old_peer.model("old-id", "old-child");
    old["context_window_tokens"] = json!(16000);
    old["thinking_levels"] = json!([{"id":"medium"}]);
    let mut new = new_peer.model("new-id", "new-child");
    new["context_window_tokens"] = json!(64000);
    new["thinking_levels"] = json!([
        {"id":"medium","extra_body":{"reasoning":{"effort":"medium"}}},
        {"id":"high","extra_body":{"reasoning":{"effort":"high"}}},
    ]);
    new["default_thinking_level"] = json!("medium");
    // A child Device operation is the step that parks on approval. Windows
    // intentionally refuses file replacement; use a readable fixture there
    // to exercise the same approval and recovery transition.
    let parent_tools = if with_process { vec![TOOL, SEND, "Bash"] } else { vec![TOOL, SEND] };
    if cfg!(windows) {
        fs::write(device.join("settle.txt"), "fixture approval target").unwrap();
    }
    let config = |child_model: &Value| json!({
        "agent":{"model_policy":{"model_id":parent_model["id"]},"tools":parent_tools},
        "models":[parent_model,child_model],
        "subagents":[{"name":"helper","description":"Fixture helper","tools":[pending_tool],
                      "model_policy":"automatic"}],
        "permission":{"preset":"workspace_default","presence":"attended",
                      "rules":[{"tools":pending_tool,"agents":"subagent","decision":"ask"}]},
        "devices":{"list":[{"id":"fixture-device","type":"local","root":device}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"fixture-device","path":device}]},
    });
    let session = create_and_submit(&engine, "resume-model-recovery", &config(&old)).await;
    parent_peer.next().await.dispatch(CALL, &json!({"template":"helper","task":"Open a fixture step","model":"old-id:medium"}));
    let parent = parent_peer.next().await;
    let dispatched = result(&parent, CALL);
    let child = dispatched["agent_id"].as_str().unwrap();
    parent.finish("Initial delegation");
    let old_request = old_peer.next().await;
    assert_eq!(old_request.request["model"], "old-child");
    let tool_name = if pending_tool == "Write" { "apply_patch" } else { pending_tool };
    assert!(tools(&old_request.request).iter().any(|tool| tool["name"] == tool_name),
        "the child receives the Device declaration");
    let opening = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let mut events = session_events::SessionEvents::subscribe(
        &engine.client, &engine.url, &engine.token, &session, &opening["observation_cursor"], BUDGET,
    ).await;
    events.until(|event, _| event == "live_snapshot").await;
    if pending_tool == "Read" {
        old_request.tool("old-write", pending_tool, &json!({"path":"settle.txt"}));
    } else {
        old_request.respond(event("response.output_item.done", json!({"output_index":0,"item":{
            "type":"custom_tool_call", "call_id":"old-write", "name":"apply_patch",
            "input":"*** Begin Patch\n*** Add File: settle.txt\n+Settle the already open step\n*** End Patch"
        }})));
    }
    let approval = eventually("child has a durable open model step awaiting approval", || {
        let rows = engine.journal(&session, child);
        let approval = rows.iter().find(|row| row.kind == "approval.started")?;
        let model = rows.iter().find(|row| row.kind == "model.call")?;
        Some((approval.content["block_id"].clone(), model.seq))
    }).await;
    let main = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let child_view = engine.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":child})).await;
    let blocks = &main["snapshot"]["pending_blocks"];
    assert_eq!(blocks, &child_view["snapshot"]["pending_blocks"]);
    assert_eq!(blocks[0]["agent_id"], child);
    assert_eq!(blocks[0]["block_id"], approval.0);
    events.until(|event, data| event == "update" && &data["snapshot"]["pending_blocks"] == blocks).await;
    drop(events);
    submit(&engine, &session, "send-replacement", "Send the updated model selection", &config(&new)).await;
    let mut parent = parent_peer.next().await;
    for (id, model_id, level) in [
        ("unknown-model", "missing", "medium"),
        ("unknown-level", "new-id", "missing"),
    ] {
        parent.tool(id, SEND, &json!({
            "agent_id":child,"task_title":"Invalid selection","task":"Ignore this",
            "model":format!("{model_id}:{level}"),
        }));
        parent = parent_peer.next().await;
        assert!(model_tool_result(&parent.request, id).contains("invalid_params"));
        assert!(!engine.journal(&session, MAIN).iter().any(|row|
            matches!(row.kind.as_str(), "tool.dispatched" | "approval.started") && row.content["call_id"] == id));
    }
    parent.tool("change-model", SEND, &json!({
        "agent_id":child,"task_title":"Model update","task":"Continue after the catalogue update",
        "model":"new-id:medium",
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "change-model"), json!({"status":"sent"}));
    parent.finish("Queued the follow-up");

    let mut omitted = config(&new);
    omitted["subagents"][0].as_object_mut().unwrap().remove("model_policy");
    submit(&engine, &session, "send-without-model", "Send another task without a model selection", &omitted).await;
    parent_peer.next().await.tool("keep-model", SEND, &json!({
        "agent_id":child,"task_title":"No model selection","task":"Keep the current model"
    }));
    let parent = parent_peer.next().await;
    assert_eq!(result(&parent, "keep-model"), json!({"status":"sent"}));
    parent.finish("Queued task without selection");
    let queued_without_model = eventually("second follow-up omits the model in the inbox", || {
        engine.db.query_row(
            "SELECT config FROM inbox WHERE session_id=?1 AND agent_id=?2 AND title='No model selection'",
            params![session, child], |row| row.get::<_, String>(0),
        ).optional().unwrap()
    }).await;
    assert!(serde_json::from_str::<Value>(&queued_without_model).unwrap()["changed"].get("model").is_none());

    let pending = |engine: &Engine| engine.db.query_row(
        "SELECT i.request_id, a.config
         FROM inbox i JOIN view_agent a USING (session_id,agent_id)
         WHERE i.session_id=?1 AND i.agent_id=?2 AND i.title='Model update'",
        params![session,child], |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?)),
    ).optional().unwrap();
    let (delivery_id, before_restart) = eventually("replacement remains in the child's inbox", || pending(&engine)).await;
    assert_eq!(serde_json::from_str::<Value>(&before_restart).unwrap()["model"]["id"], old["id"]);
    // The follow-up delivery commits before the parent's final reply. Finish
    // that Run durably so restart cannot enqueue its recovered model request.
    eventually("all three parent Runs finish before restart", || {
        let completed = engine.journal(&session, MAIN).iter().filter(|row| {
            row.kind == "run.ended" && row.content["outcome"] == "completed"
        }).count();
        (completed == 3).then_some(())
    }).await;
    #[cfg(feature = "database-contract-tests")]
    let journal_counts = cold_rows.map(|_| {
        let path = engine._dir.path().join(SQLITE_JOURNAL_READS);
        fs::File::create_new(&path).unwrap();
        path
    });
    let engine = engine.restart().await;
    assert_eq!(pending(&engine), Some((delivery_id.clone(), before_restart)));
    #[cfg(feature = "database-contract-tests")]
    let journal_baseline = if let Some(path) = &journal_counts {
        timeout(BUDGET, async {
            loop {
                let ready = engine.client.get(format!("{}/readyz", engine.url)).send().await.unwrap();
                if ready.status() == StatusCode::OK {
                    break;
                }
                assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
                sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("the restarted Engine becomes ready");
        sqlite_journal_read_count(path)
    } else {
        0
    };
    let process = if let Some(cold_rows) = cold_rows {
        submit(&engine, &session, "start-background", "Start the gated process", &config(&new)).await;
        let parent = parent_peer.next().await;
        assert!(tools(&parent.request).iter().any(|tool| tool["name"] == "Bash"));
        parent.tool("combined-process-start", "Bash", &json!({
            "intent":"Wait for the isolated fixture", "timeout_ms":1000,
            "command":"i=0; while [ ! -f combined-release ] && [ \"$i\" -lt 500 ]; do /bin/sleep .05; i=$((i+1)); done; test -f combined-release || exit 15; printf combined-process-output",
        }));
        let parent = parent_peer.next().await;
        seed_cold_directories(&engine, &session, cold_rows);
        let opening = engine.post(DIRECTORY, json!({"session_id":session})).await;
        let [entry] = opening["registered"]["entries"].as_array().unwrap().as_slice()
            else { panic!("expected the actual Bash registration: {opening}") };
        assert_eq!(entry["agent_id"], MAIN);
        assert_eq!(entry["state"], "running");
        assert!(entry["call_id"].is_string());
        assert!(opening["history"]["before"].is_string());
        let older = engine.post(DIRECTORY, json!({
            "session_id":session,"before":opening["history"]["before"],
        })).await;
        assert!(older["page"]["before"].is_string());
        assert_cold_window(&opening["history"]["entries"], "call_id", (1073..=1136).rev());
        assert_cold_window(&older["page"]["entries"], "call_id", (1009..=1072).rev());
        let windows = [opening["history"]["entries"].clone(), older["page"]["entries"].clone()];
        let cursor = opening["observation_cursor"].clone();
        let mut process_events = session_events::SessionEvents::subscribe_path(
            &engine.client, &engine.url, UPDATES, &engine.token,
            json!({"session_id":session,"observation_cursor":cursor}), BUDGET,
        ).await;
        process_events.assert_initial_heartbeat().await;
        Some((parent, entry.clone(), cursor, process_events, windows))
    } else {
        None
    };
    let reopened = engine.post(TIMELINE, json!({"session_id":session,"limit":1})).await;
    assert_eq!(reopened["snapshot"]["pending_blocks"], *blocks);
    let child_windows = if with_process {
        let recent = reopened["snapshot"]["subagents"].as_array().unwrap();
        let (cold, [active]) = recent.split_at(64) else { panic!("expected a page plus the active child") };
        assert_eq!(active["agent_id"], child);
        assert!(reopened["subagents_after"].is_string());
        let older = engine.post("/sessions/subagents/read", json!({
            "session_id":session,"after":reopened["subagents_after"],
        })).await;
        assert!(older["after"].is_string());
        let cold = json!(cold);
        assert_cold_window(&cold, "agent_id", 1..=64);
        assert_cold_window(&older["items"], "agent_id", 65..=128);

        assert!(reopened["before"].is_string());
        let earlier = engine.post(TIMELINE, json!({
            "session_id":session,"limit":1,"before":reopened["before"],
        })).await;
        let mut earlier_runs = earlier["items"].as_array().unwrap().iter().filter(|item| item["kind"] == "run");
        let earlier_run = earlier_runs.next().expect("an earlier Run");
        assert!(earlier_runs.next().is_none());
        assert_eq!(earlier_run["outcome"], "completed");
        let current_run = &reopened["snapshot"]["agents"][0]["run_id"];
        assert!(current_run.is_string());
        assert_ne!(&earlier_run["run_id"], current_run);
        let detail = engine.post(TIMELINE, json!({"session_id":session,"run_id":current_run})).await;
        assert_eq!(&detail["run"]["run_id"], current_run);
        assert!(detail["items"].as_array().unwrap().iter().any(|item| {
            item["kind"] == "tool.ended" && item["call_id"] == "combined-process-start"
        }), "the running Run contains the Bash call: {detail}");
        Some([cold, older["items"].clone()])
    } else {
        None
    };
    let mut events = session_events::SessionEvents::subscribe(
        &engine.client, &engine.url, &engine.token, &session, &reopened["observation_cursor"], BUDGET,
    ).await;
    events.until(|event, _| event == "live_snapshot").await;
    let responder = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
    let approval_receipt: Value = responder.post(format!("{}/sessions/blocks/respond", engine.url))
        .bearer_auth(&engine.token).json(&json!({
            "session_id":session,"block_id":approval.0,"response":{"kind":"approval","decision":"approved"},
        })).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(approval_receipt, json!({"status":"recorded","block_id":approval.0}));
    let (answered, _) = events.until(|event, data| {
        event == "update" && data["snapshot"]["pending_blocks"] == json!([])
    }).await;
    let answered = answered.expect("the committed answer advances the parent cursor");
    assert_ne!(Some(answered.as_str()), reopened["observation_cursor"].as_str());
    if let Some((_, _, cursor, _, _)) = &process {
        assert_eq!(engine.post(DIRECTORY, json!({
            "session_id":session,"observation_cursor":cursor,
        })).await, json!({"entries":[],"observation_cursor":cursor}));
    }
    let replacement = tokio::select! {
        turn = old_peer.next() => panic!("the first request after intake retained the old model: {}", turn.request["model"]),
        turn = new_peer.next() => turn,
    };
    assert_eq!(replacement.request["model"], "new-child");
    assert_eq!(replacement.request["reasoning"]["effort"], "medium");
    assert!(replacement.request["input"].to_string().contains("Continue after the catalogue update"));
    assert!(replacement.request["input"].to_string().contains("Keep the current model"));
    // The committed Write settles the step the old model opened; its result is
    // plain text, not a structured status object.
    let result_type = if pending_tool == "Read" { "function_call_output" } else { "custom_tool_call_output" };
    let recovered_tool = replacement.request["input"].as_array().unwrap().iter()
        .find(|item| item["type"] == result_type && item["call_id"] == "old-write")
        .and_then(|item| item["output"].as_str()).expect("paired result after recovery");
    let expected_result = if pending_tool == "Read" { "fixture approval target" } else { "written" };
    assert!(recovered_tool.contains(expected_result),
        "the recovered step must report its committed Device result: {recovered_tool}");
    let rows = engine.journal(&session, child);
    assert_eq!(rows.iter().filter(|row| row.kind == "model.call").count(), 1);
    let tool = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == "old-write").unwrap();
    let intake = rows.iter().find(|row| row.kind == "input.received" && row.content["request_id"] == delivery_id).unwrap();
    assert!(approval.1 < tool.seq && tool.seq < intake.seq);
    assert_eq!(intake.content["config"]["changed"]["model"]["id"], new["id"]);
    assert_eq!(intake.content["config"]["changed"]["context"]["window"], 64000);
    let preserve = rows.iter().find(|row| row.kind == "input.received"
        && row.content["title"] == "No model selection").unwrap();
    assert!(intake.seq < preserve.seq);
    assert!(preserve.content["config"]["changed"].get("model").is_none());
    const CHILD_RESULT: &str = "Recovered child completed";
    let child_started = Instant::now();
    replacement.finish(CHILD_RESULT);
    let (completed, update, child_frame_bytes, child_decode) = events.until_measured(|event, data| {
        event == "update" && data["subagent_changes"]["upsert"].as_array().is_some_and(|entries| {
            entries.iter().any(|entry| entry["agent_id"] == child && entry["result_preview"] == CHILD_RESULT)
        })
    }).await;
    let child_elapsed = child_started.elapsed();
    let [entry] = update["subagent_changes"]["upsert"].as_array().unwrap().as_slice()
        else { panic!("the child terminal must produce one directory change") };
    assert_eq!(entry["agent_id"], child);
    assert_eq!(entry["last_outcome"], "completed");
    assert_eq!(update["subagent_changes"]["remove"], json!([]));
    let child_bytes = serde_json::to_vec(&update["subagent_changes"]).unwrap().len();
    assert_ne!(completed.expect("the child completion advances the parent cursor"), answered);
    let process_cursor = if let Some((held_parent, registered, cursor, process_events, windows)) = process {
        assert_eq!(engine.post(DIRECTORY, json!({
            "session_id":session,"observation_cursor":cursor,
        })).await, json!({"entries":[],"observation_cursor":cursor}));
        let returned = eventually("the child's result reaches the held parent", || engine.returned(&session)).await;
        assert_eq!(returned["origin"]["agent_id"], child);
        assert_eq!(returned["body"], CHILD_RESULT);
        held_parent.finish("Started the gated process");
        Some((registered, cursor, process_events, windows))
    } else {
        None
    };
    let parent = parent_peer.next().await;
    let result_reminders: Vec<_> = parent.request["input"].as_array().unwrap().iter().filter_map(|item| {
        let body = item["content"].as_str()?;
        (item["role"] == "user" && body.starts_with("<system-reminder kind=\"subagent_result\"")).then_some(body)
    }).collect();
    let [reminder] = result_reminders.as_slice() else { panic!("expected one child result in the parent request") };
    assert!(reminder.contains(&format!("agent_id=\"{child}\"")));
    assert!(reminder.ends_with(&format!(">{CHILD_RESULT}</system-reminder>")));
    let results: Vec<_> = engine.journal(&session, MAIN).into_iter().filter(|row| {
        row.kind == "input.received" && row.content["kind"] == "subagent_result"
    }).collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].content["origin"]["agent_id"], child);
    assert_eq!(results[0].content["messages"][0]["content"], CHILD_RESULT);
    #[cfg(target_os = "macos")]
    let mut restart_process = None;
    let sample = if let Some((registered, cursor, process_events, [recent_processes, older_processes])) = process_cursor {
        drop(process_events);
        #[cfg(target_os = "macos")]
        let process_replay = process_replay::ProcessReplay::reject_settlement(&engine, &session, &registered, &cursor).await;
        let process_started = Instant::now();
        fs::write(device.join("combined-release"), "release").unwrap();
        eventually("the Device settles while the directory is disconnected", || {
            let settled: bool = engine.db.query_row(
                "SELECT EXISTS (SELECT 1 FROM view_process_directory WHERE product_id=?1 AND session_id=?2
                    AND agent_id=?3 AND process_id=?4 AND call_id=?5 AND registered=0 AND outcome='completed')",
                params![PRODUCT, session, MAIN, registered["process_id"].as_str().unwrap(), registered["call_id"].as_str().unwrap()],
                |row| row.get(0),
            ).unwrap();
            settled.then_some(())
        }).await;
        let mut resumed = session_events::SessionEvents::subscribe_path(
            &engine.client, &engine.url, UPDATES, &engine.token,
            json!({"session_id":session,"observation_cursor":cursor}), BUDGET,
        ).await;
        let (_, changes, process_bytes, process_decode) = resumed.until_measured(|event, _| event == "changes").await;
        let process_elapsed = process_started.elapsed();
        let [entry] = changes["entries"].as_array().unwrap().as_slice()
            else { panic!("expected exactly one settled process: {changes}") };
        for key in ["agent_id", "process_id", "call_id"] {
            assert_eq!(entry[key], registered[key]);
        }
        assert_eq!(entry["state"], "completed");
        assert_eq!(entry["registered"], false);
        assert_ne!(changes["observation_cursor"], cursor);
        assert_eq!(engine.post(DIRECTORY, json!({
            "session_id":session,"observation_cursor":cursor,
        })).await, changes);
        let current = &changes["observation_cursor"];
        assert_eq!(engine.post(DIRECTORY, json!({
            "session_id":session,"observation_cursor":current,
        })).await, json!({"entries":[],"observation_cursor":current}));
        let mut log = session_events::SessionEvents::subscribe_path(
            &engine.client, &engine.url, "/v1/sessions/processes/log", &engine.token, json!({
                "session_id":session,"agent_id":MAIN,"process_id":registered["process_id"],
                "call_id":registered["call_id"],"offset":0,
            }), BUDGET,
        ).await;
        let (_, output) = log.until(|event, _| event == "log").await;
        assert_eq!(output["data"], "combined-process-output");
        assert_eq!(output["base_offset"], 0);
        assert_eq!(output["next_offset"], "combined-process-output".len());
        assert_eq!(log.until(|event, _| event == "end").await.1, json!({"reason":"exited"}));
        #[cfg(target_os = "macos")]
        {
            restart_process = Some((process_replay, changes["observation_cursor"].clone()));
        }
        eprintln!("SQLite cold rows per directory = {}; child delta/frame = {child_bytes}/{child_frame_bytes} B, decode = {child_decode:?}, visible = {child_elapsed:?}; process frame = {process_bytes} B, decode = {process_decode:?}, visible after reconnect = {process_elapsed:?}", cold_rows.unwrap());
        let [recent_children, older_children] = child_windows.unwrap();
        Some(([recent_children, older_children, recent_processes, older_processes], child_bytes, process_bytes))
    } else {
        None
    };
    parent.finish("Received the recovered child result");
    if with_process {
        let notified = parent_peer.next().await;
        assert!(notified.request["input"].as_array().unwrap().iter().any(|item| {
            item["role"] == "user" && item["content"].as_str().is_some_and(|body| {
                body.starts_with("<system-reminder kind=\"background_process\"")
                    && body.contains("combined-process-output")
            })
        }));
        notified.finish("Received the process result");
    }
    let persisted = eventually("recovered child response committed", || {
        engine.journal(&session, child).into_iter().find(|row| row.kind == "model.call" && row.seq > intake.seq)
    }).await;
    assert_eq!(persisted.content["outcome"], "completed");
    let effective: String = engine.db.query_row(
        "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, child], |row| row.get(0),
    ).unwrap();
    let effective: Value = serde_json::from_str(&effective).unwrap();
    assert_eq!(effective["model"]["id"], new["id"]);
    assert_eq!(effective["model"]["thinking_level"], "medium");
    assert_eq!(effective["context"]["window"], 64000);
    if with_process {
        eventually("the parent commits the process result Run", || {
            let complete: bool = engine.db.query_row(
                "SELECT status='idle' AND last_outcome='completed' FROM view_agent
                 WHERE product_id=?1 AND session_id=?2 AND agent_id=?3",
                params![PRODUCT, session, MAIN], |row| row.get(0),
            ).unwrap();
            complete.then_some(())
        }).await;
    }
    #[cfg(target_os = "macos")]
    if let Some((replay, cursor)) = restart_process {
        replay.restart_and_replay(&engine, &session, &device, &config(&new), &cursor).await;
    }
    #[cfg(feature = "database-contract-tests")]
    if let Some(path) = &journal_counts {
        let after_business = sqlite_journal_read_count(path);
        assert_eq!(after_business, journal_baseline, "normal work must not read the journal");
        let debug = engine.post("/v1/journal", json!({
            "session_id":session,"agent_id":MAIN,"limit":1,
        })).await;
        assert_eq!(debug["items"].as_array().unwrap().len(), 1);
        let debug_reads = sqlite_journal_read_count(path) - after_business;
        assert!(debug_reads > 0, "the same probe must record the authorized Debug read");
        eprintln!("SQLite statements reading the journal, {} cold rows per directory: business={}, Debug={debug_reads}",
            cold_rows.unwrap(), after_business - journal_baseline);
    }
    engine.stop().await;
    sample
}

#[cfg(feature = "database-contract-tests")]
fn sqlite_journal_read_count(path: &std::path::Path) -> usize {
    let counts = fs::read_to_string(path).unwrap();
    for line in counts.lines() {
        assert_eq!(line, "1");
    }
    counts.lines().count()
}

fn seed_cold_directories(engine: &Engine, session: &str, rows: i64) {
    let mut writer = Connection::open_with_flags(
        engine._dir.path().join("dispatch.db"), OpenFlags::SQLITE_OPEN_READ_WRITE,
    ).unwrap();
    writer.busy_timeout(Duration::from_secs(2)).unwrap();
    let write = writer.transaction().unwrap();
    let count = write.execute(
        "WITH RECURSIVE cold(i) AS (VALUES (1) UNION ALL SELECT i + 1 FROM cold WHERE i < ?4)
         INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, parent_call_id,
             definition_name, creation_state, status, last_outcome, folded_through,
             rev, agent_rev, inbox_rev, subagent_change_rev)
         SELECT ?1, ?2, printf('a-cold-%04d', i), ?3, printf('child-call-%04d', i),
             'helper', 'created', 'idle', 'completed', 1, 1, 1, 0, 1 FROM cold",
        params![PRODUCT, session, MAIN, rows],
    ).unwrap();
    assert_eq!(count, rows as usize);
    let count = write.execute(
        "WITH RECURSIVE cold(i) AS (VALUES (1137 - ?4) UNION ALL SELECT i + 1 FROM cold WHERE i < 1136)
         INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id,
             device_id, call_id, note, start_seq, registered_at, registered, outcome, rev)
         SELECT ?1, ?2, ?3, 'fixture-cold', 'fixture-cold-device', printf('a-cold-%04d', i),
             'Cold fixture process', 10000 + i, 1, 0, 'completed', 1 FROM cold",
        params![PRODUCT, session, MAIN, rows],
    ).unwrap();
    assert_eq!(count, rows as usize);
    write.commit().unwrap();
}

fn assert_cold_window(window: &Value, key: &str, indexes: impl Iterator<Item = i32>) {
    let entries = window.as_array().expect("an array of directory rows");
    let indexes = indexes.collect::<Vec<_>>();
    assert_eq!(entries.len(), indexes.len());
    for (entry, index) in entries.iter().zip(indexes) {
        assert_eq!(entry[key], format!("a-cold-{index:04}"));
    }
}

// @scenario subagent-followup-title@01619aea56be4d52
// @scenario orchestration-rejects@31bd81066e501c25
#[tokio::test]
async fn resume_validates_titles_before_approval_and_commits_one_delivery_after_approval() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let probe = Connection::open_with_flags(
        engine._dir.path().join("dispatch.db"), OpenFlags::SQLITE_OPEN_READ_WRITE,
    ).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    probe.execute_batch(HOLD_CHILD_START).unwrap();
    let parent_model = model.model("parent", "parent");
    let mut child_model = model.model("child-choice", "child-model");
    child_model["thinking_levels"] = json!([
        {"id":"high","extra_body":{"reasoning":{"effort":"high"}}},
    ]);
    let config = |rules: Value| json!({
        "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL,SEND]},
        "models":[parent_model, child_model],
        "subagents":[{"name":"helper","description":"Fixture helper","model_policy":"automatic"}],
        "permission":{"preset":"workspace_default","presence":"attended","rules":rules},
    });
    let allow = config(json!([]));
    let ask = config(json!([{"tools":SEND,"agents":"main","decision":"ask"}]));
    let session = create_and_submit(&engine, "resume-title", &allow).await;
    let first = model.next().await;
    let declaration = tools(&first.request).iter().find(|tool| tool["name"] == SEND).unwrap();
    let schema = &declaration["parameters"];
    assert_eq!(schema["required"], json!(["agent_id","task_title","task"]));
    assert_eq!(schema["properties"]["task_title"]["type"], "string");
    assert_eq!(schema["properties"]["model"]["type"], "string");
    let raw = schema["properties"].to_string();
    assert!(raw.find("\"task_title\"").unwrap() < raw.find("\"task\"").unwrap());
    first.dispatch(CALL, &json!({"template":"helper","task":"Initial task","model":"child-choice:high"}));

    let mut turn = model.next().await;
    let dispatched: Value = result(&turn, CALL);
    let child_id = dispatched["agent_id"].as_str().unwrap();
    let reject_titles = [
        json!({"agent_id":child_id,"task":"missing title"}),
        json!({"agent_id":child_id,"task_title":"","task":"empty title"}),
        json!({"agent_id":child_id,"task_title":"  ","task":"spaces"}),
        json!({"agent_id":child_id,"task_title":7,"task":"non-string"}),
    ];
    for (index, arguments) in reject_titles.iter().enumerate() {
        let call = format!("allow-invalid-{index}");
        turn.tool(&call, SEND, arguments);
        turn = model.next().await;
        assert!(model_tool_result(&turn.request, &call).contains("invalid_params"));
    }
    submit(&engine, &session, "require-approval", "Now require approval", &ask).await;
    turn.finish("Checked invalid titles without an approval rule");
    let mut turn = model.next().await;
    for (index, arguments) in reject_titles.iter().enumerate() {
        let call = format!("ask-invalid-{index}");
        turn.tool(&call, SEND, arguments);
        turn = model.next().await;
        assert!(model_tool_result(&turn.request, &call).contains("invalid_params"));
    }
    turn.tool("unknown-child", SEND, &json!({"agent_id":"missing-child","task_title":"Valid","task":"Ignored"}));
    let turn = model.next().await;
    assert!(model_tool_result(&turn.request,"unknown-child").contains("agent_not_found"));

    turn.tool("invalid-level", SEND, &json!({
        "agent_id":child_id,"task_title":"Invalid selection","task":"Ignore this","model":"child-choice:missing",
    }));
    let turn = model.next().await;
    assert!(model_tool_result(&turn.request, "invalid-level").contains("invalid_params"));

    let arguments = json!({
        "agent_id":child_id,"task_title":"  Distinct title  ","task":"Approved body","model":"child-choice:high",
    });
    turn.tool("approved", SEND, &arguments);
    let approval = eventually("follow-up approval before dispatch", || {
        engine.journal(&session, MAIN).into_iter().find(|fact| fact.kind == "approval.started").map(|fact| fact.content)
    }).await;
    assert_eq!(approval["action"]["arguments"], arguments);
    let before = engine.journal(&session, MAIN);
    assert_eq!(before.iter().filter(|fact| fact.kind == "approval.started").count(), 1);
    assert_eq!(before.iter().filter(|fact| fact.kind == "tool.dispatched").count(), 1);
    let engine = engine.restart().await;
    let receipt = engine.post("/sessions/blocks/respond", json!({
        "session_id":session,"block_id":approval["block_id"],"response":{"kind":"approval","decision":"approved"},
    })).await;
    assert_eq!(receipt, json!({"status":"recorded","block_id":approval["block_id"]}));
    let turn = model.next().await;
    assert_eq!(result(&turn, "approved"),
        json!({"status":"sent"}));
    let pending = eventually("approved message delivered exactly once", || {
        let row: (i64, Option<String>, Option<String>, Option<i64>) = engine.db.query_row(
             "SELECT count(*),max(title),max(kind),max(wake) FROM inbox
              WHERE session_id=?1 AND agent_id=?2 AND body='Approved body'",
             params![session,child_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
        ).unwrap();
        (row.0 > 0).then_some(row)
    }).await;
    assert_eq!(pending, (1, Some("  Distinct title  ".into()), Some("user_message".into()), Some(1)));
    let queued: String = engine.db.query_row(
        "SELECT config FROM inbox WHERE session_id=?1 AND agent_id=?2 AND body='Approved body'",
        params![session,child_id], |row| row.get(0),
    ).unwrap();
    let queued: Value = serde_json::from_str(&queued).unwrap();
    assert_eq!(queued["changed"]["model"]["id"], "child-choice");
    assert_eq!(queued["changed"]["model"]["thinking_level"], "high");
    let facts = engine.journal(&session, MAIN);
    let delivery = facts.iter().filter(|fact| fact.kind == "tool.dispatched" && fact.content["call_id"] == "approved")
        .collect::<Vec<_>>();
    assert_eq!(delivery.len(), 1);
    assert!(delivery[0].delivery_digest.is_some());
    assert_eq!(facts.iter().filter(|fact| fact.kind == "tool.dispatched").count(), 2);
    turn.finish("Approved follow-up sent");
    engine.stop().await;
}

// The fork boundary: a child dispatched inside the copied prefix is history,
// not a live subagent of the new session (BL-05, BL-07, F-07).
// @scenario resume-send-prefix@744d41148f506f71
#[tokio::test]
async fn resume_rejects_a_child_that_only_exists_in_the_forked_prefix() {
    let engine = Engine::start().await;
    let mut parent_peer = Responses::start().await;
    let mut child_peer = Responses::start().await;
    let parent_model = parent_peer.model("parent-id", "parent");
    let child_model = child_peer.model("child-id", "child");
    let config = json!({
        "agent":{"model_policy":{"model_id":"parent-id"},"tools":[TOOL,SEND]},
        "models":[parent_model,child_model],
        "subagents":[{"name":"helper","description":"Fixture helper","model_policy":{"model_id":"child-id"}}],
        "permission":{"preset":"workspace_default"},
    });
    let source = create_and_submit(&engine, "fork-prefix", &config).await;
    let parent = parent_peer.next().await;
    parent.dispatch(CALL, &json!({"template":"helper","task_title":"Prefix","task":"Task in the prefix"}));
    let parent = parent_peer.next().await;
    let dispatched = result(&parent, CALL);
    let child_id = dispatched["agent_id"].as_str().unwrap().to_owned();
    assert_eq!(dispatched["status"], "dispatched");
    parent.finish("Prefix run done");

    // The source Run ends while the child is still open. The source timeline
    // exposes the committed boundary as a fork checkpoint.
    eventually("source run boundary", || {
        engine.journal(&source, MAIN).into_iter().find(|row| row.kind == "run.ended")
    }).await;
    let timeline = engine.post("/sessions/timeline/read", json!({"session_id":source})).await;
    let checkpoint = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run")
        .and_then(|item| item["fork_checkpoint_id"].as_str())
        .expect("completed source Run publishes a fork checkpoint");
    let forked = engine.post("/sessions/fork", json!({
        "session_id":source,"checkpoint_id":checkpoint,"request_id":"fork-prefix-1",
    })).await;
    assert_eq!(forked["status"], "created");
    assert_eq!(forked["main_agent_id"], MAIN);
    assert_eq!(forked["request_id"], "fork-prefix-1");
    let target = forked["session_id"].as_str().unwrap().to_owned();
    assert_ne!(target, source);
    let inherited = json!([{
        "source_session_id": source,
        "agent_id": child_id,
        "name": "helper",
        "task_title": "Prefix",
    }]);
    let target_opening = engine
        .post("/sessions/timeline/read", json!({"session_id": target}))
        .await;
    assert_eq!(target_opening["snapshot"]["agents"][0]["agent_id"], MAIN);
    assert_eq!(
        target_opening["snapshot"]["agents"][0]["inherited_subagents"],
        inherited,
    );
    // The copied prefix carries the dispatch history...
    let copied = engine.journal(&target, MAIN);
    assert!(copied.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == CALL),
        "the prefix must contain the historical dispatch");
    // The new session starts with an empty active subagent set (BL-07, F-07).
    let children: i64 = engine.db.query_row(
        "SELECT count(*) FROM view_agent WHERE session_id=?1 AND parent_agent_id IS NOT NULL",
        [&target], |row| row.get(0),
    ).unwrap();
    assert_eq!(children, 0, "the fork must not copy the source's child");

    // Resuming the historical child id in the forked session is rejected
    // before any dispatch: the prefix record is not a live subagent.
    submit(&engine, &target, "resume-in-fork", "Try to resume the prefix child.", &config).await;
    let turn = parent_peer.next().await;
    turn.tool("prefix-resume", SEND, &json!({
        "agent_id":child_id,"task_title":"Revive","task":"Should be rejected",
    }));
    let turn = parent_peer.next().await;
    let rejection = model_tool_result(&turn.request, "prefix-resume");
    assert!(rejection.contains("agent_not_found"), "rejection: {rejection}");
    let rows = engine.journal(&target, MAIN);
    assert!(!rows.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == "prefix-resume"),
        "the rejected resume must not dispatch");
    let deliveries: i64 = engine.db.query_row(
        "SELECT count(*) FROM inbox WHERE session_id=?1 AND kind='user_message'",
        [&target], |row| row.get(0),
    ).unwrap();
    assert_eq!(deliveries, 0, "nothing may reach the historical child");
    turn.finish("Fork handled the rejection");
    eventually("fork's own Run settles", || {
        let closed = engine.journal(&target, MAIN).iter()
            .filter(|row| row.kind == "run.ended").count();
        (closed == 2).then_some(())
    }).await;
    for (path, request_id, status) in [
        ("/sessions/archive", "archive-fork-prefix", "archived"),
        ("/sessions/restore", "restore-fork-prefix", "restored"),
    ] {
        assert_eq!(engine.post(path, json!({
            "session_id":target, "request_id":request_id,
        })).await["status"], status);
    }
    let restored_opening = engine
        .post("/sessions/timeline/read", json!({"session_id": target}))
        .await;
    assert_eq!(restored_opening["snapshot"]["agents"][0]["agent_id"], MAIN);
    assert_eq!(restored_opening["snapshot"]["agents"][0]["inherited_subagents"], inherited);
    let nested = engine.post("/sessions/fork", json!({
        "session_id":target, "checkpoint_id":checkpoint, "request_id":"fork-prefix-2",
    })).await;
    let nested_opening = engine
        .post("/sessions/timeline/read", json!({"session_id": nested["session_id"]}))
        .await;
    assert_eq!(nested_opening["snapshot"]["agents"][0]["agent_id"], MAIN);
    assert_eq!(nested_opening["snapshot"]["agents"][0]["inherited_subagents"], inherited);

    // The child still lives in the SOURCE session: resuming there succeeds and
    // its result is delivered only to the source (F-07).
    submit(&engine, &source, "resume-in-source", "Resume in the source.", &config).await;
    let turn = parent_peer.next().await;
    turn.tool("source-resume", SEND, &json!({
        "agent_id":child_id,"task_title":"Continue","task":"Still alive in the source",
    }));
    let turn = parent_peer.next().await;
    assert_eq!(result(&turn, "source-resume"), json!({"status":"sent"}));
    turn.finish("Source resume sent");
    // The child's first Run has been open the whole time; finishing it lets the
    // queued follow-up start the child's second Run.
    let open_child = child_peer.next().await;
    assert!(open_child.request["input"].to_string().contains("Task in the prefix"));
    open_child.finish("First task done");
    let wake = parent_peer.next().await;
    wake.finish("Noted the first return");
    let child = child_peer.next().await;
    assert!(child.request["input"].to_string().contains("Still alive in the source"));
    child.finish("Child finished in the source");
    let wake = parent_peer.next().await;
    wake.finish("Noted the second return");
    if std::env::var_os("MCP_TEST_TRACE").is_some() {
        for fact in engine.journal(&source, MAIN) {
            eprintln!("SOURCE {} {}", fact.seq, fact.kind);
        }
        for fact in engine.journal(&source, &child_id) {
            eprintln!("CHILD {} {}", fact.seq, fact.kind);
        }
        let mut stmt = engine.db.prepare(
            "SELECT kind, title, body FROM inbox WHERE session_id=?1 ORDER BY arrival").unwrap();
        for row in stmt.query_map([&source], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?))
        }).unwrap() {
            let (kind, title, body) = row.unwrap();
            eprintln!("INBOX {kind} {title} {}", &body[..body.len().min(80)]);
        }
    }
    // The child's result is read back only by the source session's own wake
    // Run (F-07); deliveries are consumed at intake, so the journal input is
    // the durable record of where it landed.
    let returned = eventually("the second child result reaches the source run", || {
        engine.journal(&source, MAIN).into_iter().find(|row| {
            row.kind == "input.received"
                && row.content["messages"][0]["content"] == "Child finished in the source"
        })
    }).await;
    assert_eq!(returned.content["origin"]["agent_id"], child_id,
        "the result is attributed to the child that produced it");
    let foreign_results: i64 = engine.db.query_row(
        "SELECT count(*) FROM journal WHERE session_id=?1 AND type='input.received'
         AND json_extract(content,'$.messages[0].content')
             IN ('First task done','Child finished in the source')",
        [&target], |row| row.get(0),
    ).unwrap();
    assert_eq!(foreign_results, 0,
        "neither child result may reach the forked session");

    let source_reference = &restored_opening["snapshot"]["agents"][0]["inherited_subagents"][0];
    let source_session = source_reference["source_session_id"].as_str().unwrap();
    let source_agent = source_reference["agent_id"].as_str().unwrap();
    let timeline_route = "/sessions/timeline/read";
    let source_target = json!({"session_id": source_session, "agent_id": source_agent});
    let child_opening = engine.post(timeline_route, source_target.clone()).await;
    assert_eq!(child_opening["snapshot"]["agent_id"], source_agent);
    let child_run = child_opening["items"].as_array().unwrap().iter()
        .filter(|item| item["kind"] == "run")
        .max_by_key(|item| item["seq"].as_i64())
        .expect("the referenced source child has completed Runs");
    let run_id = child_run["run_id"].as_str().unwrap();
    let detail_request = json!({"session_id": source_session, "agent_id": source_agent, "run_id": run_id});
    let detail = engine.post(timeline_route, detail_request.clone()).await;
    assert_eq!(detail["run"]["run_id"], run_id);
    assert_eq!(detail["run"]["agent_id"], source_agent);
    assert!(detail["items"].as_array().unwrap().iter().any(|item| {
        item["kind"] == "assistant_message" && item["text"] == "Child finished in the source"
    }));
    let (status, error) = engine.post_response(timeline_route, json!({
        "session_id": target, "agent_id": source_agent, "run_id": run_id,
    })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"], "AGENT_NOT_FOUND");

    let subscription = json!({
        "session_id": source_session, "agent_id": source_agent,
        "observation_cursor": child_opening["observation_cursor"],
    });
    let mut events = session_events::SessionEvents::subscribe_request(
        &engine.client, &engine.url, &engine.token, subscription.clone(), BUDGET,
    ).await;
    let (cursor, _) = events.until(|event, _| event == "live_snapshot").await;
    assert!(cursor.is_none());

    assert_eq!(engine.post("/sessions/archive", json!({
        "session_id": source_session, "request_id": "archive-fork-source", "close_active": true,
    })).await["status"], "archived");
    let (cursor, closed) = events.until(|event, _| event == "closed").await;
    assert!(cursor.is_none());
    assert_eq!(closed, json!({"reason": "access_revoked"}));
    assert!(timeout(BUDGET, events.response.chunk()).await.unwrap().unwrap().is_none());

    for (route, request) in [
        (timeline_route, source_target),
        (timeline_route, detail_request),
        ("/sessions/updates/subscribe", subscription),
    ] {
        let (status, error) = engine.post_response(route, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{route}: {error}");
        assert_eq!(error["error"], "AGENT_NOT_FOUND");
    }
    let retained = engine.post(timeline_route, json!({"session_id": target})).await;
    assert_eq!(retained["snapshot"]["agents"][0]["inherited_subagents"], inherited);
    engine.stop().await;
}
