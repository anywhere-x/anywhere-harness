//! BL-30: the agent name a dispatch declares is fixed with the creation fact.

use super::*;

const LIST: &str = "ListSubagents";
const CHILD_RESULT: &str = "Agent-name fixture complete";
const PARENT_MODEL: &str = "agent-name-parent";
const CHILD_MODEL: &str = "agent-name-child";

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

fn child_id(session: &str, call: &str) -> String {
    let digest = Sha256::digest(format!("{session}\0{call}").as_bytes());
    format!("c-{}", &format!("{digest:x}")[..12])
}

const PARENT_ID: &str = "agent-name-parent-id";
const CHILD_ID: &str = "agent-name-child-id";

/// Two definitions: `explore` with a label and `reviewer` without one.
fn config(model: &Responses, explore_label: Value) -> Value {
    json!({
        "agent":{"model_policy":{"model_id":PARENT_ID},"tools":[TOOL, LIST]},
        "models":[model.model(PARENT_ID, PARENT_MODEL), model.model(CHILD_ID, CHILD_MODEL)],
        "permission":{"preset":"workspace_default"},
        "subagents":[
            {"name":"explore","label":explore_label,"description":"Explore one synthetic task",
             "model_policy":{"model_id":CHILD_ID}},
            {"name":"reviewer","description":"Review one synthetic task",
             "model_policy":{"model_id":CHILD_ID}},
        ],
    })
}

/// The accepted cases of the scenario, as (call id, dispatch arguments).
fn accepted() -> Vec<(&'static str, Value)> {
    vec![
        // 1. A declared name, kept verbatim.
        ("name-declared", json!({"template":"explore","name":"日志侦探","task_title":"Declared","task":"First"})),
        // 3. No name: the template's display name (its label, or its definition name).
        ("name-omitted-label", json!({"template":"explore","task":"Second"})),
        ("name-omitted-definition", json!({"template":"reviewer","task":"Third"})),
        // 4. Empty and blank mean "not declared"; surrounding whitespace is trimmed.
        ("name-empty", json!({"template":"explore","name":"","task":"Fourth"})),
        ("name-blank", json!({"template":"explore","name":" \t ","task":"Fifth"})),
        ("name-padded", json!({"template":"explore","name":" 排查员 ","task":"Sixth"})),
        // 5. Two children of one template may share a name.
        ("name-twin-a", json!({"template":"explore","name":"日志侦探","task":"Seventh"})),
        ("name-twin-b", json!({"template":"explore","name":"日志侦探","task":"Eighth"})),
        // 6. An emoji, a hyphen and a circled digit survive untranslated.
        ("name-emoji", json!({"template":"explore","name":"🛠️ 修复-①","task":"Ninth"})),
    ]
}

/// One model request carries one tool call. Answer the pending parent request
/// with one dispatch (SA-01: dispatching never blocks the parent), then let the
/// child run and finish. Requests are classified by their model, never assumed
/// to arrive in a fixed order: the parent may be asked again before the child's
/// creation delivery is applied. Returns the parent's next pending request.
async fn dispatch_round(model: &mut Responses, parent: Turn, call: &str, arguments: &Value) -> Turn {
    assert_eq!(parent.request["model"], PARENT_MODEL);
    parent.dispatch(call, arguments);
    // The parent is usually asked again before the child's creation delivery is
    // applied. Hold that request open (it is only answered once this returns)
    // and keep reading until the child has run; then hand the parent back.
    let mut pending: Option<Turn> = None;
    let mut child_ran = false;
    let next = loop {
        let turn = model.next().await;
        if turn.request["model"] == CHILD_MODEL {
            assert!(!child_ran, "{call}: the child runs exactly once");
            turn.finish(CHILD_RESULT);
            child_ran = true;
            if let Some(parent) = pending.take() {
                break parent;
            }
        } else {
            assert!(pending.is_none(), "{call}: the parent is not asked twice while held");
            pending = Some(turn);
        }
    };
    assert!(child_ran, "{call}: the child runs");
    assert_eq!(next.request["model"], PARENT_MODEL, "{call}: the parent continues");
    next
}

/// Start the session and return its id together with the first parent turn.
async fn start(engine: &Engine, model: &mut Responses, request_id: &str, explore_label: Value) -> (String, Turn) {
    let session = engine
        .submit_first_message(request_id, config(model, explore_label))
        .await;
    let parent = model.next().await;
    assert_eq!(parent.request["model"], PARENT_MODEL);
    (session, parent)
}

/// `(template name, agent name)` of one listed child.
fn listed<'a>(listed: &'a Value, session: &str, call: &str) -> (&'a str, &'a str) {
    let id = child_id(session, call);
    let entry = listed["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agent_id"] == id)
        .unwrap_or_else(|| panic!("child of {call} is listed"));
    (
        entry["name"].as_str().unwrap(),
        entry["agent_name"].as_str().unwrap_or_else(|| panic!("{} has an agent_name: {entry}", entry["agent_id"])),
    )
}

/// The public directory read (`/sessions/subagents/read`), by child id.
async fn public_directory(engine: &Engine, session: &str) -> std::collections::BTreeMap<String, Value> {
    let page = engine.post("/sessions/subagents/read", json!({"session_id": session})).await;
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["agent_id"].as_str().unwrap().to_owned(), row.clone()))
        .collect()
}

// @scenario subagent-agent-name@a589833aba8352e3
// @scenario subagent-contract@31db12d98c944cf7
// @proves BL-30 BL-01 SA-02 SA-06
#[tokio::test]
async fn a_dispatched_child_keeps_the_agent_name_fixed_with_its_creation_fact() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let cases = accepted();
    let (session, mut parent) = start(&engine, &mut model, "agent-name", json!("探索者")).await;
    for (call, arguments) in &cases {
        parent = dispatch_round(&mut model, parent, call, arguments).await;
    }
    parent.tool("list-names", LIST, &json!({}));
    let listed_turn = model.next().await;
    let page = structured(&listed_turn, "list-names");
    assert_eq!(page["total"], cases.len() as i64);
    let by_call = |call: &str| listed(&page, &session, call);
    // The template name and the agent name are two different fields.
    assert_eq!(by_call("name-declared"), ("explore", "日志侦探"));
    // Omitted: the template's label, or its definition name when it has no label.
    assert_eq!(by_call("name-omitted-label"), ("explore", "探索者"));
    assert_eq!(by_call("name-omitted-definition"), ("reviewer", "reviewer"));
    // Empty, blank and padded names.
    assert_eq!(by_call("name-empty"), ("explore", "探索者"));
    assert_eq!(by_call("name-blank"), ("explore", "探索者"));
    assert_eq!(by_call("name-padded"), ("explore", "排查员"));
    // Two children of one template share a name and stay distinct by id.
    assert_eq!(by_call("name-twin-a"), ("explore", "日志侦探"));
    assert_eq!(by_call("name-twin-b"), ("explore", "日志侦探"));
    assert_ne!(child_id(&session, "name-twin-a"), child_id(&session, "name-twin-b"));
    // Verbatim: an emoji, a hyphen and a circled digit.
    assert_eq!(by_call("name-emoji"), ("explore", "🛠️ 修复-①"));
    listed_turn.finish("Names verified");
    eventually("parent consumed the last child result", || {
        engine.journal(&session, MAIN).iter().any(|row| row.kind == "run.ended").then_some(())
    }).await;

    // SA-03 / BL-30: the creation fact and the view row both carry the name.
    let declared = child_id(&session, "name-declared");
    let child_journal = engine.journal(&session, &declared);
    let created = one(&child_journal, "session.created");
    assert_eq!(created.content["name"], "explore");
    assert_eq!(created.content["agent_name"], "日志侦探");
    // The public directory and the model tool agree.
    let directory = public_directory(&engine, &session).await;
    for (call, _) in &cases {
        let (template, agent_name) = by_call(call);
        let row = &directory[&child_id(&session, call)];
        assert_eq!((row["name"].as_str(), row["agent_name"].as_str()), (Some(template), Some(agent_name)), "{call}");
    }
    engine.stop().await;
}

// @scenario subagent-agent-name@a589833aba8352e3
// @proves BL-30 SA-06 CF-11
#[tokio::test]
async fn a_fixed_agent_name_does_not_follow_a_later_label_change() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    // Step 1: a child dispatched while the label is 探索者.
    let (session, parent) = start(&engine, &mut model, "agent-name-label", json!("探索者")).await;
    let parent = dispatch_round(&mut model, parent, "name-before", &json!({"template":"explore","name":"日志侦探","task":"Before"})).await;
    // End this run so the renamed configuration is read with the next input.
    parent.finish("First round");
    eventually("first parent run ended", || {
        engine.journal(&session, MAIN).iter().any(|row| row.kind == "run.ended").then_some(())
    }).await;
    let before: Option<String> = engine.db.query_row(
        "SELECT agent_name FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, child_id(&session, "name-before")], |row| row.get(0),
    ).unwrap();
    assert_eq!(before.as_deref(), Some("日志侦探"));

    // Step 2: the product renames the label and the new configuration takes effect.
    let receipt = engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"rename-label","input":{"kind":"message","text":"Continue"},
        "config":config(&model, json!("探路者")),
    })).await;
    assert_eq!(receipt["status"], "accepted");
    // Step 3: a new dispatch without a name takes the new label. The renamed
    // configuration wakes a fresh parent request.
    // A configuration takes effect when its input is read, at a step boundary
    // (CF-11), so the parent may be asked once more under the old list. Answer
    // those steps with plain text until the request itself shows the new label.
    let definitions = |turn: &Turn| {
        turn.request["input"].as_array().unwrap().iter()
            .filter(|item| item["role"] == "system")
            .filter_map(|item| item["content"].as_str())
            .find(|text| text.starts_with("<available-subagent-templates>"))
            .expect("the parent sees the definition list")
            .to_owned()
    };
    let mut parent = model.next().await;
    let mut steps = 0;
    while !definitions(&parent).contains(r#"<template name="explore" label="探路者""#) {
        steps += 1;
        assert!(steps <= 5, "the renamed configuration is read within a few steps: {}", definitions(&parent));
        parent.finish("Continue");
        parent = model.next().await;
    }
    let parent = dispatch_round(&mut model, parent, "name-after", &json!({"template":"explore","task":"After"})).await;
    parent.tool("list-after-rename", LIST, &json!({}));
    let listed_turn = model.next().await;
    let page = structured(&listed_turn, "list-after-rename");
    assert_eq!(page["total"], 2);
    // CF-11: the template's display name on the listing follows the configuration
    // in force now. This is what proves the renamed configuration was read.
    let label_now = page["agents"].as_array().unwrap().iter()
        .find(|row| row["agent_id"] == child_id(&session, "name-after")).unwrap()["label"].clone();
    assert_eq!(label_now, "探路者", "the renamed configuration is in force for the listing");
    // The existing child keeps the name fixed with its creation fact.
    assert_eq!(listed(&page, &session, "name-before"), ("explore", "日志侦探"));
    // The new child took the new label.
    assert_eq!(listed(&page, &session, "name-after"), ("explore", "探路者"));
    listed_turn.finish("Rename verified");
    let directory = public_directory(&engine, &session).await;
    let before = &directory[&child_id(&session, "name-before")];
    // The template's display name follows the current configuration (CF-11)...
    assert_eq!(before["label"], "探路者");
    // ...while the child's own name does not (BL-30).
    assert_eq!(before["agent_name"], "日志侦探");
    assert_eq!(directory[&child_id(&session, "name-after")]["agent_name"], "探路者");
    engine.stop().await;
}

// @scenario subagent-agent-name@a589833aba8352e3
// @scenario orchestration-rejects@cfef7db57c2a3156
// @proves BL-30 BL-03
#[tokio::test]
async fn an_out_of_rule_agent_name_is_refused_before_dispatch() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let (session, mut parent) = start(&engine, &mut model, "agent-name-refused", json!("探索者")).await;
    // Step 7: 65 characters; 22 CJK characters (66 bytes); a line break in the middle.
    let refused: Vec<(&str, String)> = vec![
        ("name-too-long", "a".repeat(65)),
        ("name-too-many-bytes", "字".repeat(22)),
        ("name-control", "a\nb".to_owned()),
    ];
    // Each refused call ends the parent's step without a child, so the parent is
    // asked again at once and the next refusal can be attempted.
    let mut results = Vec::new();
    for (call, name) in &refused {
        parent.dispatch(call, &json!({"template":"explore","name":name,"task":"Refused"}));
        parent = model.next().await;
        assert_eq!(parent.request["model"], PARENT_MODEL, "{call}: no child runs for a refused dispatch");
        results.push((call.to_owned(), model_tool_result(&parent.request, call)));
    }
    parent.finish("Refusals seen");
    let rows = eventually("parent terminal", || {
        let rows = engine.journal(&session, MAIN);
        rows.iter().any(|row| row.kind == "run.ended").then_some(rows)
    }).await;
    for (call, result) in &results {
        assert!(result.contains("invalid_params"), "{call}: {result}");
        // Refused before dispatch: no tool.dispatched row for the call.
        assert!(!rows.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == *call), "{call}");
        let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == *call);
        assert!(
            ended.is_some_and(|row| row.content["outcome"] == "failed"),
            "{call}: a refused dispatch ends as a failed tool call"
        );
    }
    // No child row, no delivery, nothing in the public directory.
    let children: i64 = engine.db.query_row(
        "SELECT count(*) FROM view_agent WHERE session_id=?1 AND parent_agent_id=?2",
        params![session, MAIN], |row| row.get(0),
    ).unwrap();
    assert_eq!(children, 0);
    let page = engine.post("/sessions/subagents/read", json!({"session_id": session})).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 0);
    assert!(engine.returned(&session).is_none());
    engine.stop().await;
}
