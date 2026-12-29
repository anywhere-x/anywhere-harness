use super::*;

const STOP: &str = "StopSubagent";

fn structured(turn: &Turn, id: &str) -> Value {
    let output = model_tool_result(&turn.request, id);
    let body = output
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .unwrap()
        .strip_suffix("</tool-result>")
        .unwrap();
    serde_json::from_str(body).unwrap_or_else(|_| panic!("expected structured result for {id}: {body}"))
}

// The tool half of the initiator scenario: the product stop covers the user
// half. A stop the main agent sends through the tool must land in a delivery
// that declares the parent as the initiator (BL-08), return `stopping`
// without waiting for the wind-down (BL-10), and reject unknown targets and
// subagent callers before anything is dispatched (BL-09, BL-11).
// @scenario subagent-stop-initiator@3edf1db614717728
// @scenario stop-one-subagent@34eb4a5ba1d6c208
// @scenario subagent-lifecycle@a8ea2d7d6817634d
// @scenario argument-schema-refusal@8bb49aa4529b5216
// @proves BL-08 BL-09 BL-10 BL-11
#[tokio::test]
async fn stop_tool_records_a_parent_initiated_stop_that_winds_down_the_child() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let parent_model = model.model("stop-tool-parent-id", "stop-tool-parent");
    let child_model = model.model("stop-tool-child-id", "stop-tool-child");
    let config = |tools: Value| json!({
        "agent":{"model_policy":{"model_id":parent_model["id"]},"tools":tools},
        "models":[parent_model.clone(), child_model.clone()],
        "permission":{"preset":"workspace_default"},
        "subagents":[{"name":"explore","description":"Stop tool fixture",
                      "model_policy":{"model_id":child_model["id"]}}],
    });
    let session = engine
        .submit_first_message("stop-tool", config(json!([TOOL, STOP])))
        .await;

    let parent = model.next().await;
    let declaration = tools(&parent.request)
        .iter()
        .find(|tool| tool["name"] == STOP)
        .expect("the main agent sees the stop tool");
    assert_eq!(declaration["parameters"]["required"], json!(["agent_id"]));
    assert_eq!(declaration["parameters"]["additionalProperties"], false);
    parent.dispatch(CALL, &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}));
    let parent = model.next().await;
    let dispatched = structured(&parent, CALL);
    assert_eq!(dispatched["status"], "dispatched");
    let child_id = dispatched["agent_id"].as_str().unwrap().to_owned();
    parent.finish("Delegated the fixture task");

    // TL-03 trims the main-only tools from the child's manifest; a call that
    // still arrives is rejected as invalid_params before any dispatch (BL-09).
    let mut child = model.next().await;
    assert_eq!(child.request["model"], "stop-tool-child");
    assert!(tools(&child.request).iter().all(|tool| tool["name"] != STOP));
    child.tool("child-stop", STOP, &json!({"agent_id":child_id}));
    let mut child = model.next().await;
    assert!(model_tool_result(&child.request, "child-stop").contains("invalid_params"));
    assert!(
        engine.journal(&session, &child_id).iter().all(|row| row.kind != "tool.dispatched"),
        "a subagent caller must not dispatch the stop tool"
    );

    // Unknown targets are rejected before dispatch as well (BL-11).
    super::resume::submit(&engine, &session, "stop-unknown", "Stop a missing child", &config(json!([TOOL, STOP]))).await;
    let parent = model.next().await;
    parent.tool("stop-missing", STOP, &json!({"agent_id":"c-missing"}));
    let parent = model.next().await;
    assert!(model_tool_result(&parent.request, "stop-missing").contains("agent_not_found"));

    // TL-31: an undeclared argument is refused by name, before anything is dispatched.
    parent.tool("stop-extra", STOP, &json!({"agent_id":child_id,"reason":"finished"}));
    let parent = model.next().await;
    let refused = model_tool_result(&parent.request, "stop-extra");
    assert!(refused.contains("invalid_params"), "{refused}");
    assert!(refused.contains(r#"additionalProperties: not a declared property of StopSubagent"#), "{refused}");
    assert!(refused.contains("$[\\\"reason\\\"]"), "the refusal names the argument to remove: {refused}");
    assert!(refused.contains("The tool was not dispatched."), "{refused}");
    assert!(!refused.contains("finished"), "the refusal echoes no argument value: {refused}");

    // The real stop returns immediately and records the parent initiator.
    parent.tool("stop-child", STOP, &json!({"agent_id":child_id}));
    let parent = model.next().await;
    assert_eq!(structured(&parent, "stop-child"), json!({"status":"stopping"}));
    parent.finish("Stop requested");
    timeout(BUDGET, child.reply.closed())
        .await
        .expect("the stop cancels the child's open model call");

    eventually("the child run ends stopped by the parent", || {
        let rows = engine.journal(&session, &child_id);
        let ended = rows.iter().find(|row| row.kind == "run.ended")?;
        (ended.content["outcome"] == "interrupted"
            && ended.content["stop_reason"]["kind"] == "parent_stopped"
            && ended.content["message"]["by"] == "parent")
        .then_some(())
    })
    .await;
    let rows = engine.journal(&session, MAIN);
    let stop = rows
        .iter()
        .find(|row| row.kind == "tool.dispatched" && row.content["call_id"] == "stop-child")
        .expect("the accepted stop dispatched");
    assert!(stop.delivery_digest.is_some(), "the stop writes its delivery in the dispatch transaction");
    assert!(
        !rows.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == "stop-missing"),
        "the rejected stop must not dispatch"
    );
    let returned = eventually("the stopped child's return reaches the parent", || {
        engine.journal(&session, MAIN).into_iter().find(|row| {
            row.kind == "input.received"
                && row.content["kind"] == "subagent_result"
                && row.content["origin"]["agent_id"] == child_id
        })
    })
    .await;
    assert_eq!(returned.content["title"], format!("{CHILD_TITLE} (stopped)"));
    model.next().await.finish("Noted the stopped child's return");

    // TL-05: a catalogue without the tool neither declares nor authorizes it.
    super::resume::submit(&engine, &session, "stop-trimmed", "Trim the stop tool", &config(json!([TOOL]))).await;
    let parent = model.next().await;
    assert!(tools(&parent.request).iter().all(|tool| tool["name"] != STOP));
    parent.tool("stop-after-trim", STOP, &json!({"agent_id":child_id}));
    let parent = model.next().await;
    assert!(
        model_tool_result(&parent.request, "stop-after-trim")
            .contains("This tool is unavailable in the configured tool catalogue.")
    );
    assert!(
        engine.journal(&session, MAIN).iter().all(|row| {
            row.kind != "tool.dispatched" || row.content["call_id"] != "stop-after-trim"
        }),
        "a trimmed tool must not dispatch"
    );
    parent.finish("Catalogue checked");
    engine.stop().await;
}

// An `ask` rule parks the stop before dispatch; releasing the approval commits
// exactly one delivery (HK-05).
// @scenario subagent-stop-initiator@3edf1db614717728
// @proves BL-08 BL-10
#[tokio::test]
async fn stop_tool_asks_for_approval_and_delivers_once_released() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let parent_model = model.model("stop-ask-parent-id", "stop-ask-parent");
    let child_model = model.model("stop-ask-child-id", "stop-ask-child");
    let config = || json!({
        "agent":{"model_policy":{"model_id":parent_model["id"]},"tools":[TOOL, STOP]},
        "models":[parent_model.clone(), child_model.clone()],
        "permission":{"preset":"workspace_default","presence":"attended",
                      "rules":[{"tools":STOP,"agents":"main","decision":"ask",
                                "reason":"Confirm stopping a child."}]},
        "subagents":[{"name":"explore","description":"Stop approval fixture",
                      "model_policy":{"model_id":child_model["id"]}}],
    });
    let session = engine.submit_first_message("stop-approval", config()).await;
    let parent = model.next().await;
    parent.dispatch(CALL, &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}));
    let parent = model.next().await;
    let dispatched = structured(&parent, CALL);
    let child_id = dispatched["agent_id"].as_str().unwrap().to_owned();
    parent.finish("Delegated the fixture task");
    let mut child = model.next().await;

    super::resume::submit(&engine, &session, "stop-with-approval", "Stop with approval", &config()).await;
    let parent = model.next().await;
    parent.tool("stop-approved", STOP, &json!({"agent_id":child_id}));
    let approval = eventually("the stop parks on approval before dispatch", || {
        engine
            .journal(&session, MAIN)
            .into_iter()
            .find(|fact| fact.kind == "approval.started")
            .map(|fact| fact.content)
    })
    .await;
    assert_eq!(approval["action"]["name"], STOP);
    assert_eq!(approval["action"]["arguments"], json!({"agent_id":child_id}));
    assert!(
        !engine.journal(&session, MAIN).iter().any(|fact| {
            fact.kind == "tool.dispatched" && fact.content["call_id"] == "stop-approved"
        }),
        "nothing dispatches while the approval is open"
    );
    let receipt = engine
        .post(
            "/sessions/blocks/respond",
            json!({
                "session_id":session,"block_id":approval["block_id"],
                "response":{"kind":"approval","decision":"approved"},
            }),
        )
        .await;
    assert_eq!(receipt["status"], "recorded");
    let parent = model.next().await;
    assert_eq!(structured(&parent, "stop-approved"), json!({"status":"stopping"}));
    parent.finish("Stop approved and sent");
    timeout(BUDGET, child.reply.closed())
        .await
        .expect("the released stop cancels the child's open model call");

    eventually("the child run ends stopped by the parent", || {
        let rows = engine.journal(&session, &child_id);
        let ended = rows.iter().find(|row| row.kind == "run.ended")?;
        (ended.content["outcome"] == "interrupted"
            && ended.content["stop_reason"]["kind"] == "parent_stopped")
        .then_some(())
    })
    .await;
    let rows = engine.journal(&session, MAIN);
    let dispatched: Vec<_> = rows
        .iter()
        .filter(|fact| fact.kind == "tool.dispatched" && fact.content["call_id"] == "stop-approved")
        .collect();
    assert_eq!(dispatched.len(), 1, "the released approval commits the delivery exactly once");
    assert!(dispatched[0].delivery_digest.is_some());
    engine.stop().await;
}
