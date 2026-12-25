use sha2::Digest;

use super::{
    eventually, json, one, Engine, Responses, Sha256, Value, CALL, CHILD_TASK,
    CHILD_TITLE, MAIN, PARENT_SEED,
};

// @scenario config-no-request-config@f300788eeedbbebd
// @proves CF-01
#[tokio::test]
async fn a_message_without_an_effective_model_is_rejected_before_a_run() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine
        .post(
            "/sessions/create",
            json!({"request_id":"no-config", "main_agent_id":MAIN}),
        )
        .await;
    let session = created["session_id"].as_str().unwrap();
    let timeline = || engine.post("/sessions/timeline/read", json!({"session_id":session}));
    assert_eq!(timeline().await["snapshot"]["queued_inputs"], json!([]));
    let message = |request_id: &str, config: Option<Value>| {
        let mut body = json!({
            "session_id":session, "request_id":request_id,
            "input":{"kind":"message","text":"Check whether a model is configured"},
        });
        if let Some(config) = config {
            body["config"] = config;
        }
        body
    };

    // Neither a missing `config` nor a `config` without `model` may borrow a
    // model from the deployment configuration: there is none to borrow.
    for (request_id, body) in [
        ("without-config", message("without-config", None)),
        (
            "without-model",
            message("without-model", Some(json!({
                "agent":{"name":"assistant","tools":["Read"]},
                "permission":{"preset":"readonly"}
            }))),
        ),
    ] {
        let accepted = engine.post("/sessions/inputs/submit", body).await;
        assert_eq!(accepted, json!({"request_id":request_id,"status":"accepted"}));
        eventually(request_id, || {
            let rows = engine.journal(session, MAIN);
            assert!(!rows.iter().any(|row| row.kind == "run.started"));
            rows.iter()
                .find(|row| row.kind == "input.rejected" && row.content["request_id"] == request_id)
                .map(|row| assert_eq!(row.content["error"]["code"], "INVALID_CONFIG"))
        }).await;
    }
    let rejected_timeline = timeline().await;
    assert_eq!(rejected_timeline["snapshot"]["queued_inputs"], json!([]));
    for request_id in ["without-config", "without-model"] {
        assert!(rejected_timeline["items"].as_array().unwrap().iter().any(|item| {
            item["kind"] == "input.rejected" && item["request_id"] == request_id
                && item["error"]["code"] == "INVALID_CONFIG"
        }));
    }
    let unread: Option<String> = engine
        .db
        .query_row(
            "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2",
            [&session, MAIN],
            |row| row.get(0),
        )
        .unwrap();
    assert!(unread.is_none(), "no configuration may be effective yet");

    // The same agent, on the same session, starts running as soon as the
    // product brings its own model.
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            message(
                "with-model",
                Some(json!({
                    "agent":{"model_policy":{"model_id":"product-model-id"},"tools":[]},
                    "models":[model.model("product-model-id", "product-model")],
                    "permission":{"preset":"readonly"}
                })),
            ),
        )
        .await;
    assert_eq!(receipt, json!({"request_id":"with-model","status":"accepted"}));
    let turn = model.next().await;
    assert_eq!(turn.request["model"], "product-model");
    turn.finish("The product supplied the model");
    let rows = eventually("the configured run ends", || {
        let rows = engine.journal(session, MAIN);
        rows.iter()
            .any(|row| row.kind == "run.ended")
            .then_some(rows)
    })
    .await;
    // One run reads a complete intake batch, not one row: the product's message
    // and the environment baseline (CF-19) are both `input.received`. The
    // product's request is identified by its own request id and stays unique;
    // the baseline is the step-boundary producer's own row.
    let received: Vec<_> = rows
        .iter()
        .filter(|row| row.kind == "input.received" && row.content["request_id"] == "with-model")
        .collect();
    let [received] = received.as_slice() else {
        panic!(
            "the request must be read exactly once, got {} rows: {:?}",
            received.len(),
            rows.iter()
                .filter(|row| row.kind == "input.received")
                .map(|row| (
                    row.content["source"].as_str(),
                    row.content["kind"].as_str(),
                    row.content["request_id"].as_str(),
                ))
                .collect::<Vec<_>>()
        );
    };
    assert_eq!(received.content["source"], "inbox");
    assert_eq!(received.content["kind"], "user_message");
    assert_eq!(
        received.content["config"]["agent"]["model_policy"]["model_id"],
        "product-model-id"
    );
    let refused: Vec<_> = rows
        .iter()
        .filter(|row| {
            row.kind == "input.received"
                && matches!(
                    row.content["request_id"].as_str(),
                    Some("without-config" | "without-model")
                )
        })
        .collect();
    assert!(
        refused.is_empty(),
        "the two refused requests left nothing to read"
    );
    let baseline: Vec<_> = rows
        .iter()
        .filter(|row| row.kind == "input.received" && row.content["source"] == "environment")
        .collect();
    assert_eq!(baseline.len(), 1, "one environment baseline per run");
    assert_eq!(baseline[0].content["kind"], "system_notice");
    engine.stop().await;
}

// @scenario subagent-budget-step-override@9356d5797254d0c4
// @proves CF-11 K-14
#[tokio::test]
async fn a_child_definition_overrides_only_the_written_budget_key_and_stops_at_its_own_cap() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine
        .post("/sessions/create", json!({"request_id":"child-budget","main_agent_id":MAIN}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session, "request_id":"initial",
                "input":{"kind":"message","text":PARENT_SEED},
                "config":{
                    "agent":{
                        "model_policy":{"model_id":"budget-parent-id"},
                        "tools":["DispatchSubagent"],
                        "budget":{"max_steps":500, "max_wall_s":777}
                    },
                    "models":[model.model("budget-parent-id", "budget-parent"), model.model("budget-child-id", "budget-child")],
                    "permission":{"preset":"readonly"},
                    "subagents":[{
                        "name":"capped", "description":"Run one synthetic step-budget fixture",
                        "model_policy":{"model_id":"budget-child-id"},
                        "budget":{"max_steps":20}
                    }]
                }
            }),
        )
        .await;
    assert_eq!(receipt, json!({"request_id":"initial","status":"accepted"}));
    model.next().await.dispatch(
        CALL,
        &json!({"template":"capped", "task_title":CHILD_TITLE, "task":CHILD_TASK}),
    );
    let first = model.next().await;
    let second = model.next().await;
    // Dispatching returns at once, so both agents have an open model request.
    // The parent's is parked unanswered: it advances no step and issues no
    // further request while the child runs, so every later request is the child's.
    let (parent, child) = if first.request["model"] == "budget-child" {
        (second, first)
    } else {
        (first, second)
    };
    assert_eq!(child.request["model"], "budget-child");
    let digest = Sha256::digest(format!("{session}\0{CALL}").as_bytes());
    let child_id = format!("c-{}", &format!("{digest:x}")[..12]);
    let parent_steps = |filter: &str| -> i64 {
        engine
            .db
            .query_row(
                &format!(
                    "SELECT count(*) FROM journal WHERE session_id=?1 AND agent_id=?2 AND type=?3"
                ),
                [&session, MAIN, filter],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(
        parent_steps("run.ended"),
        0,
        "the parked parent has not ended"
    );

    // The persisted child configuration is the complete one: the written key is
    // overridden and the unwritten key keeps the parent's value. The parent's
    // own configuration is not modified.
    let budget_of = |agent: &str| -> Value {
        let raw: String = engine
            .db
            .query_row(
                "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2",
                [&session, agent],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str::<Value>(&raw).unwrap()
    };
    assert_eq!(
        budget_of(&child_id)["budget"],
        json!({"max_steps":20, "max_wall_s":777})
    );
    assert_eq!(budget_of(MAIN)["agent"]["budget"], json!({"max_steps":500, "max_wall_s":777}));

    // The definition declares no `tools`, so the child inherits the parent's
    // catalogue, which holds `DispatchSubagent`. Each child turn offers that
    // call; the catalogue lists it, so the refusal is the role check -- only the
    // main agent may dispatch -- reported as `invalid_params`. It is refused
    // before any dispatch, so only the step budget can end this run. Answering
    // child requests 1..=19 each produces the next child request. After the
    // twentieth child step is closed the next step boundary stops the run, so
    // no twenty-first child request ever arrives.
    let refused_as = |request: &Value, call: &str| -> bool {
        super::model_tool_result(request, call).contains("invalid_params")
    };
    let mut turn = child;
    for step in 1..20_u64 {
        if step > 1 {
            assert!(
                refused_as(&turn.request, &format!("forged-child-{}", step - 1)),
                "turn {step} sees the previous call refused"
            );
        }
        turn.tool(
            &format!("forged-child-{step}"),
            "DispatchSubagent",
            &json!({"name":"capped"}),
        );
        turn = model.next().await;
        assert_eq!(turn.request["model"], "budget-child", "turn {}", step + 1);
    }
    // Child request 20: answer it with the last refused call; the budget then ends the run.
    assert!(
        refused_as(&turn.request, "forged-child-19"),
        "turn 20 sees the nineteenth call refused"
    );
    turn.tool(
        "forged-child-20",
        "DispatchSubagent",
        &json!({"name":"capped"}),
    );
    let rows = eventually("the child ends on its step budget", || {
        let rows = engine.journal(&session, &child_id);
        rows.iter()
            .any(|row| row.kind == "run.ended")
            .then_some(rows)
    })
    .await;
    let terminal = one(&rows, "run.ended");
    assert_eq!(terminal.content["outcome"], "completed");
    assert_eq!(terminal.content["stop_reason"]["kind"], "max_steps_reached");
    assert_eq!(
        rows.iter().filter(|row| row.kind == "step.started").count(),
        20
    );
    assert_eq!(
        rows.iter().filter(|row| row.kind == "step.ended").count(),
        20,
        "every started step is closed; the budget stops the run before step 21 begins"
    );

    // Side effects: every forged call was refused before dispatch. Each one is
    // closed as a failed tool result and none was ever dispatched, so the child
    // never tried to act on the parent's behalf and nothing was sent to a Device.
    let tool_ends: Vec<_> = rows.iter().filter(|row| row.kind == "tool.ended").collect();
    assert_eq!(tool_ends.len(), 20, "one closed result per forged call");
    for row in &tool_ends {
        let call = row.content["call_id"].as_str().unwrap();
        assert!(call.starts_with("forged-child-"), "unexpected call {call}");
        assert_eq!(row.content["outcome"], "failed", "{call}");
        assert_eq!(
            row.content["message"]["outcome"], "invalid_params",
            "{call}"
        );
    }
    assert!(
        !rows.iter().any(|row| row.kind == "tool.dispatched"),
        "a refused call is never dispatched"
    );

    // The budget is judged per agent: the twenty child steps are not the parent's.
    // The parent's own cap is unchanged and it ends within it, on its own answer.
    assert_eq!(budget_of(MAIN)["agent"]["budget"], json!({"max_steps":500, "max_wall_s":777}));
    assert_eq!(
        parent_steps("run.ended"),
        0,
        "the parked parent has not ended"
    );
    parent.finish("Parent finished independently of the child's budget");
    let parent_rows = eventually("the parent ends on its own", || {
        let rows = engine.journal(&session, MAIN);
        rows.iter()
            .any(|row| row.kind == "run.ended")
            .then_some(rows)
    })
    .await;
    let parent_terminal = one(&parent_rows, "run.ended");
    assert_eq!(
        parent_terminal.content["stop_reason"]["kind"],
        "model_completed"
    );
    assert!(
        parent_rows
            .iter()
            .filter(|row| row.kind == "step.started")
            .count()
            < 20,
        "the parent's own run never approached its cap"
    );

    // The child's result wakes the parent once more; answer it so the fixture
    // shuts down with no model request left open.
    let woken = model.next().await;
    assert_eq!(woken.request["model"], "budget-parent");
    woken.finish("Parent read the child result");
    eventually("the parent's follow-up run ends", || {
        (parent_steps("run.ended") == 2).then_some(())
    })
    .await;
    engine.stop().await;
}
