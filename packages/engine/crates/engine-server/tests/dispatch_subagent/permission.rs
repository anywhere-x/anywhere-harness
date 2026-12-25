//! A child definition may only narrow the main agent's permission. The real
//! Engine is driven over the Responses HTTP adapter; the assertions read
//! committed journal rows, the agent directory, and the exact tool text the
//! model receives.

use sha2::Digest;

use super::{Engine, MAIN, Responses, Sha256, Value, eventually, json, model_tool_result, one};

const PARENT: &str = "permission-parent";
const CHILD: &str = "permission-child";

// @scenario subagent-permission-widening-rejected@8a5fb431c81cadcb
// @proves CF-11 PM-25 PM-28
#[tokio::test]
async fn a_widening_child_permission_is_refused_by_field_and_creates_no_child() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    // The main agent selects `workspace_default`: its write scope is
    // `{workspace}` and `{tmp}`. Placeholder text is compared, never a real
    // directory, so the fixture needs no Device and no workspace.
    let parent_model = model.model("permission-parent-id", PARENT);
    let child_model = model.model("permission-child-id", CHILD);
    let definition = |name: &str, scope: &str, label: &str| {
        json!({
            "name":name, "label":label, "description":"Run one synthetic permission fixture",
            "model_policy":{"model_id":"permission-child-id"},
            "permission":{
                "preset":"readonly_deny", "name":label, "description":"Only the declared directory",
                "paths":{"write":{"allow":[scope]}},
            },
        })
    };
    // Both candidates declare a legal preset reference and a display name. The
    // only difference is the write scope: `{workspace}-old` is a sibling of the
    // parent directory, `{workspace}/src` lies underneath it. Each names the
    // field it widens, so the refusal cannot be the missing-description error
    // that `derive` reports first for an undeclared path change.
    let refused = definition("wide", "{workspace}-old", "Outside scope");
    let admitted = definition("narrow", "{workspace}/src", "Source only");
    let session = engine
        .submit_first_message(
            "child-permission",
            json!({
                "agent":{"model_policy":{"model_id":"permission-parent-id"},"tools":["DispatchSubagent"]},
                "models":[parent_model,child_model],
                "permission":{"preset":"workspace_default"},
                "subagents":[refused, admitted],
            }),
        )
        .await;
    let parent = model.next().await;
    assert_eq!(parent.request["model"], PARENT);
    parent.dispatch("widening", &dispatch("wide"));
    let parent = model.next().await;

    // 1. The widening call is refused by naming the widening field. It is not
    //    reported as an illegal preset reference, and the refusal reaches the
    //    model as the tool result of that very call.
    let result = model_tool_result(&parent.request, "widening");
    let refusal = structured(&result, "widening");
    assert_eq!(refusal["code"], "invalid_params", "{result}");
    let detail = refusal["detail"].as_str().unwrap();
    assert!(
        detail.contains("permission.paths.write.allow"),
        "the refusal must name the widening field: {detail}"
    );
    assert!(
        !detail.contains("preset"),
        "a legal preset reference is not the error: {detail}"
    );

    // 2. The refusal happened before dispatch: no tool was dispatched, no
    //    child was created, and the child this call would have produced does
    //    not exist. The same refusal is what the model read, byte for byte.
    let refused_id = child_id(&session, "widening");
    let rows = eventually("the refused call is closed", || {
        let rows = engine.journal(&session, MAIN);
        rows.iter()
            .any(|row| row.kind == "tool.ended" && row.content["call_id"] == "widening")
            .then_some(rows)
    })
    .await;
    let ended = &rows
        .iter()
        .find(|row| row.kind == "tool.ended" && row.content["call_id"] == "widening")
        .unwrap()
        .content;
    assert_eq!(ended["outcome"], "failed", "{ended}");
    assert_eq!(ended["message"]["outcome"], "invalid_params", "{ended}");
    assert_eq!(ended["message"]["is_error"], true, "{ended}");
    assert_eq!(
        ended["message"]["content"],
        json!({"code":"invalid_params","detail":detail}).to_string(),
        "the committed refusal is the structured reason the model read"
    );
    assert!(
        result.ends_with(&format!(
            ">{}</tool-result>",
            ended["message"]["content"].as_str().unwrap()
        )),
        "the model reads the committed refusal verbatim: {result}"
    );
    assert!(
        !rows
            .iter()
            .any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == "widening"),
        "a refused call is never dispatched"
    );
    assert!(engine.journal(&session, &refused_id).is_empty());
    assert_eq!(children(&engine, &session), 0, "no child exists yet");

    // 3. The narrowing call is accepted. `{workspace}/src` lies under the
    //    parent's `{workspace}`, so the child is created and its effective
    //    permission keeps the declared preset reference and display name.
    parent.dispatch("narrowing", &dispatch("narrow"));
    let first = model.next().await;
    let second = model.next().await;
    let (parent, child) = if first.request["model"] == CHILD {
        (second, first)
    } else {
        (first, second)
    };
    assert_eq!(child.request["model"], CHILD);
    assert_eq!(parent.request["model"], PARENT);
    let admitted_id = child_id(&session, "narrowing");
    let dispatched = structured(
        &model_tool_result(&parent.request, "narrowing"),
        "narrowing",
    );
    assert_eq!(dispatched["agent_id"], admitted_id);
    assert_eq!(dispatched["status"], "dispatched");
    let child_rows = eventually("the child is created and reads its task", || {
        let rows = engine.journal(&session, &admitted_id);
        rows.iter()
            .any(|row| row.kind == "input.received" && row.content["kind"] == "user_message")
            .then_some(rows)
    })
    .await;
    let created = one(&child_rows, "session.created");
    assert_eq!(created.content["parent_agent_id"], MAIN);
    assert_eq!(created.content["name"], "narrow");
    let task = child_rows
        .iter()
        .find(|row| row.kind == "input.received" && row.content["kind"] == "user_message")
        .unwrap();
    // The child's effective permission is the declared narrowing, merged with
    // the parent's upper bound: the preset reference and the display name are
    // both kept, the write scope is exactly what was declared, and the
    // switches come from the parent, not from the child's preset.
    let permission = &task.content["config"]["permission"];
    assert_eq!(permission["preset"], "readonly_deny");
    assert_eq!(permission["name"], "Source only");
    assert_eq!(permission["description"], "Only the declared directory");
    assert_eq!(
        permission["paths"]["write"]["allow"],
        json!(["{workspace}/src"]),
        "{permission}"
    );
    assert_eq!(permission["presence"], "attended");
    assert_eq!(permission["attitude"], "cautious");
    assert!(
        permission["paths"]["write"]["deny"]
            .as_array()
            .is_some_and(Vec::is_empty),
        "the parent declares no write deny, so the child inherits none: {permission}"
    );

    // 4. Side effects: exactly one child exists, and it is the admitted one.
    assert_eq!(children(&engine, &session), 1);
    assert!(engine.journal(&session, &refused_id).is_empty());
    let rows = engine.journal(&session, MAIN);
    let dispatched: Vec<_> = rows
        .iter()
        .filter(|row| row.kind == "tool.dispatched")
        .collect();
    assert_eq!(dispatched.len(), 1);
    assert_eq!(dispatched[0].content["call_id"], "narrowing");
    assert_eq!(dispatched[0].content["child_agent_id"], admitted_id);

    // Let the fixture shut down with no model request left open.
    child.finish("Child completed the narrowing fixture");
    eventually("child terminal", || {
        engine
            .journal(&session, &admitted_id)
            .iter()
            .any(|row| row.kind == "run.ended")
            .then_some(())
    })
    .await;
    parent.finish("Parent finished independently");
    eventually("parent's first run ends", || {
        let rows = engine.journal(&session, MAIN);
        (rows.iter().filter(|row| row.kind == "run.ended").count() == 1).then_some(())
    })
    .await;
    let woken = model.next().await;
    assert_eq!(woken.request["model"], PARENT);
    woken.finish("Parent read the child result");
    eventually("parent's follow-up run ends", || {
        let rows = engine.journal(&session, MAIN);
        (rows.iter().filter(|row| row.kind == "run.ended").count() == 2).then_some(())
    })
    .await;
    engine.stop().await;
}

fn dispatch(name: &str) -> Value {
    json!({"template":name,"task_title":"Check the declared scope","task":"Report the fixture result"})
}

fn child_id(session: &str, call: &str) -> String {
    let digest = Sha256::digest(format!("{session}\0{call}").as_bytes());
    format!("c-{}", &format!("{digest:x}")[..12])
}

/// The tool text is `<tool-result>` + the structured result body + `</tool-result>`.
fn structured(text: &str, call: &str) -> Value {
    let body = text
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .and_then(|rest| rest.strip_suffix("</tool-result>"))
        .unwrap_or_else(|| panic!("expected one structured result for {call}: {text}"));
    serde_json::from_str(body)
        .unwrap_or_else(|_| panic!("expected a JSON tool result for {call}: {text}"))
}

fn children(engine: &Engine, session: &str) -> i64 {
    engine
        .db
        .query_row(
            "SELECT count(*) FROM view_agent WHERE session_id=?1 AND parent_agent_id=?2",
            [&session, MAIN],
            |row| row.get(0),
        )
        .unwrap()
}
