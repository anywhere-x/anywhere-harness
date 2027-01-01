//! Signed Engine and the real Responses model HTTP adapter.

use super::*;

const STATUS: &str = "SubagentStatus";
const CHILD: &str = "status-child";
const LONG: &str = "These are the details of the work. 第二段证据包含多字节字符。\n";

fn result(turn: &Turn, id: &str) -> Value {
    let output = model_tool_result(&turn.request, id);
    let body = output.strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body)).unwrap().strip_suffix("</tool-result>").unwrap();
    serde_json::from_str(body).unwrap_or_else(|_| panic!("expected structured result for {id}"))
}

fn assert_summary_fields(summary: &Value) {
    let expected = [
        "agent_id", "view", "run_id", "rev", "run", "name", "agent_name", "state",
        "current_run_id", "last_title", "last_outcome", "suspended", "awaiting",
        "state_truncated", "recent", "progress_truncated", "latest_report",
    ];
    let fields = summary.as_object().expect("structured summary");
    assert_eq!(fields.len(), expected.len(), "unexpected summary fields: {:?}", fields.keys());
    for field in expected {
        assert!(fields.contains_key(field), "missing summary field: {field}");
    }
}

fn child_call(turn: Turn, step: usize, name: &str, arguments: Value, report: &str) {
    let mut events = event("response.output_text.delta", json!({"delta":report}));
    events.push_str(&event("response.output_item.done", json!({"output_index":1,"item":{
        "type":"function_call","call_id":format!("child-work-{step}"),"name":name,"arguments":arguments.to_string(),
    }})));
    turn.respond(events);
}

async fn inspect(model: &mut Responses, parent: Turn, id: &str, args: Value) -> (Turn, Value) {
    parent.tool(id, STATUS, &args);
    let parent = model.next().await;
    let value = result(&parent, id);
    (parent, value)
}

// @scenario subagent-progress-facts@4c5493d263269965
// @scenario subagent-observation-optional-arguments@2f7f8516ef98477b
// @scenario subagent-status-fixed-run@630e572586c65f73
// @scenario stop-status-views@b5c9036f118da1b2
// @scenario timeline-tool-card-hydration@556753609e9bea18
// @proves BL-20 BL-24 BL-25 BL-26
#[tokio::test]
async fn status_reads_authoritative_work_and_old_records_over_model_http() {
    // The child needs a Local Device so its Read/Write steps really commit;
    // those committed facts are what the status views read back.
    let (engine, device) = Engine::start_with_local_device().await;
    for name in ["evidence.txt", "successor.txt"] {
        std::fs::write(device.join(name), "fixture evidence").unwrap();
    }
    let mut model = Responses::start().await;
    let mut config = observation_config(&model);
    config["subagents"][0]["tools"] = json!([STATUS, "Read"]);
    config["devices"] = json!({"list":[{"id":"fixture-device","type":"local","root":device}]});
    config["workspaces"] = json!({
        "active":"fixture","list":[{"id":"fixture","device":"fixture-device","path":device}],
    });
    config["permission"] = json!({"preset":"workspace_default","rules":[
        {"tools":"Read","agents":"subagent","decision":"allow"},
    ]});
    let session = create_and_submit(&engine, "status-http", &config).await;
    let parent = model.next().await;
    let schema = tools(&parent.request).iter().find(|tool| tool["name"] == STATUS)
        .expect("SubagentStatus in the model HTTP catalogue");
    assert_eq!(schema["strict"], false);
    assert_eq!(schema["parameters"]["required"], json!(["agent_id"]));
    let prompt = parent.request["input"].as_array().unwrap().iter()
        .filter(|part| part["role"] == "system").filter_map(|part| part["content"].as_str())
        .collect::<Vec<_>>().join("\n");
    for example in [r#"{"agent_id":"c-example"}"#, r#"{"agent_id":"c-example","view":"history"}"#,
        r#"{"agent_id":"c-example","view":"item","item_id":"card:42"}"#] {
        assert!(prompt.contains(example));
    }
    parent.dispatch(CALL, &json!({"template":"worker","task_title":"Committed work","task":"Save evidence"}));
    let (mut parent, mut child) = (None, None);
    for _ in 0..2 {
        let turn = model.next().await;
        if turn.request["model"] == CHILD { child = Some(turn); } else { parent = Some(turn); }
    }
    let mut parent = parent.unwrap();
    let child = child.unwrap();
    assert!(!tools(&child.request).iter().any(|tool| tool["name"] == STATUS));
    let dispatched = result(&parent, CALL);
    let child_id = dispatched["agent_id"].as_str().unwrap();
    let long = LONG.repeat(150);
    let report = format!("{long}\ntoken=synthetic-report-credential");
    // Each step is a real, authorized Device read rather than a model echo.
    child_call(child, 1, "Read", json!({"path":"evidence.txt"}), &report);
    for step in 2..13 {
        let child = model.next().await;
        assert_eq!(child.request["model"], CHILD);
        child_call(child, step, "Read", json!({"path":"evidence.txt"}), &format!("Public work {step}"));
    }
    let child = model.next().await;
    assert_eq!(child.request["model"], CHILD);
    let (turn, running) = inspect(&mut model, parent, "running-summary", json!({"agent_id":child_id})).await;
    assert_eq!(running["state"], "running");
    assert!(running["run"]["outcome"].is_null());
    let (turn, running_history) = inspect(&mut model, turn, "running-history", json!({"agent_id":child_id,"view":"history"})).await;
    assert_eq!(running_history["has_more"], true);

    child_call(child, 13, "Read", json!({"path":"evidence.txt"}), "New work outside the original history bound");
    let final_child_turn = model.next().await;
    assert_eq!(final_child_turn.request["model"], CHILD);
    let (turn, original_tail) = inspect(&mut model, turn, "running-history-tail", json!({
        "agent_id":child_id,"view":"history","cursor":running_history["next_cursor"],
    })).await;
    assert_eq!(original_tail["run_id"], running_history["run_id"]);
    assert_eq!(original_tail["has_more"], false);
    let original_items = original_tail["items"].as_array().unwrap();
    assert_eq!(original_items.last().unwrap()["item_id"], "tool:child-work-12");
    assert!(original_items.iter().all(|row| row["step"] != 13));

    let (turn, refreshed) = inspect(&mut model, turn, "refreshed-history", json!({
        "agent_id":child_id,"view":"history",
    })).await;
    assert_eq!(refreshed["items"], running_history["items"]);
    let (turn, refreshed_tail) = inspect(&mut model, turn, "refreshed-history-tail", json!({
        "agent_id":child_id,"view":"history","cursor":refreshed["next_cursor"],
    })).await;
    assert_eq!(refreshed_tail["run_id"], running_history["run_id"]);
    assert_eq!(refreshed_tail["has_more"], false);
    let updated_items = refreshed_tail["items"].as_array().unwrap();
    assert_eq!(&updated_items[..original_items.len()], original_items);
    assert_eq!(updated_items[original_items.len()]["preview"], "New work outside the original history bound");
    assert_eq!(updated_items.last().unwrap()["item_id"], "tool:child-work-13");
    final_child_turn.finish("The child finished the work");
    eventually("child terminal", || engine.journal(&session, child_id).iter()
        .any(|f| f.kind == "run.ended").then_some(())).await;
    let (turn, expired) = inspect(&mut model, turn, "expired-history", json!({
        "agent_id":child_id,"view":"history","cursor":running_history["next_cursor"],
    })).await;
    assert_eq!(expired["code"], "cursor_expired");
    parent = turn;
    let before = engine.journal(&session, child_id).len();

    parent.tool("bad-placeholder", STATUS, &json!({"agent_id":child_id,"view":"history","run_id":"latest","cursor":"{}","item_id":"."}));
    parent = model.next().await;
    let rejected = result(&parent, "bad-placeholder");
    assert_eq!(rejected["code"], "invalid_params");
    assert!(rejected["detail"].as_str().unwrap().contains("omit cursor, item_id and run_id"));
    assert!(!engine.journal(&session, MAIN).iter().any(|f| f.kind == "tool.dispatched" && f.content["call_id"] == "bad-placeholder"));

    let (turn, summary) = inspect(&mut model, parent, "summary", json!({"agent_id":child_id})).await;
    assert_eq!(summary["state"], "idle");
    assert_eq!(summary["run"]["outcome"], "completed");
    let first_run = summary["run_id"].as_str().unwrap().to_owned();
    let recent = summary["recent"].as_array().unwrap();
    assert_eq!(recent.iter().map(|item| item["step"].as_u64().unwrap()).collect::<Vec<_>>(), [12, 13, 14]);
    assert_eq!(recent[0]["tools"][0]["name"], "Read");
    assert_eq!(recent[0]["tools"][0]["status"], "completed", "recent tool records: {recent:?}");
    assert!(recent[0]["tools"][0].get("message").is_none());
    assert_summary_fields(&summary);
    assert_eq!(summary["latest_report"]["preview"], "The child finished the work");

    let (turn, history) = inspect(&mut model, turn, "history", json!({"agent_id":child_id,"view":"history"})).await;
    assert_eq!(history["run_id"], first_run);
    assert_eq!(history["has_more"], true);
    assert_eq!(history["background_included"], false);
    let first = history["items"].as_array().unwrap();
    assert_eq!(first[0]["kind"], "run");
    let item = first.iter().find(|row| row["kind"] == "model.call.content").unwrap()["item_id"].as_str().unwrap().to_owned();
    let tool = first.iter().find(|row| row["item_id"] == "tool:child-work-1").unwrap();
    assert_eq!(tool["preview"], "Read: completed");
    assert!(tool["last_seq"].as_u64() > tool["seq"].as_u64());
    let (mut turn, first_chunk) = inspect(&mut model, turn, "item-0", json!({"agent_id":child_id,"view":"item","item_id":item})).await;
    assert_eq!(first_chunk["run_id"], first_run);
    assert_eq!(first_chunk["offset"], 0);
    assert_eq!(first_chunk["has_more"], true);
    let mut chunk = first_chunk;
    let mut text = String::new();
    for page in 1..10 {
        assert_eq!(chunk["offset"], text.chars().count());
        text.push_str(chunk["text"].as_str().unwrap());
        if chunk["has_more"] == false { break; }
        (turn, chunk) = inspect(&mut model, turn, &format!("item-{page}"), json!({"agent_id":child_id,"view":"item","item_id":item,"cursor":chunk["next_cursor"]})).await;
    }
    assert_eq!(chunk["has_more"], false);
    assert_eq!(chunk["total_chars"], text.chars().count());
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(body["content"], format!("{long}\n[redacted]"));

    let (turn, detail) = inspect(&mut model, turn, "tool-item", json!({"agent_id":child_id,"view":"item","item_id":"tool:child-work-1"})).await;
    let body: Value = serde_json::from_str(detail["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["name"], "Read");
    assert_eq!(body["outcome"], "completed");
    assert_eq!(body["arguments"]["path"], "evidence.txt");
    assert!(body["message"]["content"].as_str().unwrap().contains("fixture evidence"));
    assert!(body.get("result_seq").is_none() && body.get("tool_state_update").is_none());
    assert_eq!(before, engine.journal(&session, child_id).len());

    // Deliver a successor via the real pump while the parent retains the original cursor.
    deliver_followup(&engine, &session, child_id);
    let child = model.next().await;
    assert_eq!(child.request["model"], CHILD);
    child_call(child, 20, "Read", json!({"path":"successor.txt"}), "Successor work");
    let child = model.next().await;
    assert_eq!(child.request["model"], CHILD);
    child.finish("The successor finished");
    eventually("successor terminal", || (engine.journal(&session, child_id).iter()
        .filter(|f| f.kind == "run.ended").count() == 2).then_some(())).await;

    let (turn, wrong_scope) = inspect(&mut model, turn, "foreign-cursor", json!({
        "agent_id":"c-other","view":"history","cursor":history["next_cursor"],
    })).await;
    assert_eq!(wrong_scope["code"], "invalid_params");
    let (turn, latest) = inspect(&mut model, turn, "latest-history", json!({"agent_id":child_id,"view":"history"})).await;
    let new_run = latest["run_id"].as_str().unwrap();
    assert_ne!(new_run, first_run);
    assert_eq!(latest["previous_run_id"], first_run);
    let (turn, old_item) = inspect(&mut model, turn, "old-item", json!({"agent_id":child_id,"view":"item","item_id":"tool:child-work-1"})).await;
    assert_eq!(old_item["run_id"], first_run);
    let (turn, wrong_run) = inspect(&mut model, turn, "wrong-item-run", json!({
        "agent_id":child_id,"view":"item","item_id":"tool:child-work-1","run_id":new_run,
    })).await;
    assert_eq!(wrong_run["code"], "item_not_found");
    let (turn, historical) = inspect(&mut model, turn, "historical-summary", json!({"agent_id":child_id,"run_id":first_run})).await;
    assert_eq!(historical["run_id"], first_run);
    assert_eq!(historical["current_run_id"], new_run);
    assert_summary_fields(&historical);
    let mut page = history;
    let mut turn = turn;
    let mut positions = Vec::new();
    for index in 1..6 {
        assert_eq!(page["run_id"], first_run);
        for row in page["items"].as_array().unwrap() {
            assert_eq!(row["run_id"], first_run);
            positions.push((row["seq"].as_i64().unwrap(), row["idx"].as_i64().unwrap()));
        }
        if page["has_more"] == false { break; }
        (turn, page) = inspect(&mut model, turn, &format!("original-history-{index}"), json!({
            "agent_id":child_id,"view":"history","cursor":page["next_cursor"],
        })).await;
    }
    assert_eq!(page["has_more"], false);
    assert!(positions.len() > 20 && positions.windows(2).all(|pair| pair[0] < pair[1]));
    let facts = engine.journal(&session, MAIN);
    assert!(facts.iter().any(|row| row.kind == "tool.ended" && row.content["call_id"] == "summary"
        && row.content["text_result_policy"] == "source_bounded"));
    turn.finish("Inspected committed status");
    engine.stop().await;
}

// @proves BL-21 BL-27
#[tokio::test]
async fn status_rejects_foreign_sessions_and_products_before_approval() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let config = observation_config(&model);
    let (session, child, turn) = completed_reader(
        &engine, &mut model, "status-owner", &config, "Only the owning parent can see this report",
    ).await;
    let (owner, summary) = inspect(&mut model, turn, "owner-status", json!({"agent_id":child})).await;
    assert_eq!(summary["latest_report"]["preview"], "Only the owning parent can see this report");
    owner.finish("Owner finished inspecting");
    completed_parent(&engine, &session, 1).await;
    let child_facts = engine.journal(&session, &child).len();

    let mut gated = config;
    gated["permission"] = json!({
        "preset":"workspace_default", "rules":[{"tools":STATUS,"decision":"ask"}],
    });
    let other = register_product(&engine.client, &engine.url, "status-other-product").await;
    let (status, body) = engine.post_as(&other, "/sessions/inputs/submit",
        message(&session, "foreign-message", "Inspect the original session", &gated),
    ).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "SESSION_NOT_FOUND");

    for (token, case) in [(&engine.token, "other-session"), (&other, "other-product")] {
        let (status, opened) = engine.post_as(token, "/sessions/create", json!({
            "main_agent_id":MAIN,"request_id":case,
        })).await;
        assert!(status.is_success());
        let requester = opened["session_id"].as_str().unwrap();
        assert_ne!(requester, session);
        let (status, receipt) = engine.post_as(token, "/sessions/inputs/submit",
            message(requester, "inspect", "Try to inspect a foreign child", &gated),
        ).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(receipt, json!({"request_id":"inspect","status":"accepted"}));
        let turn = model.next().await;
        let (turn, rejected) = inspect(&mut model, turn, case, json!({"agent_id":child})).await;
        assert_eq!(rejected["code"], "agent_not_found");
        assert!(rejected.get("latest_report").is_none());
        let rows = engine.journal(requester, MAIN);
        assert!(!rows.iter().any(|row| matches!(row.kind.as_str(), "approval.started" | "tool.dispatched")));
        let ended = one(&rows, "tool.ended");
        assert_eq!(ended.content["call_id"], case);
        assert_eq!(ended.content["message"]["outcome"], "invalid_params");
        turn.finish("Foreign child rejected");
        completed_parent(&engine, requester, 1).await;
    }
    assert_eq!(engine.journal(&session, &child).len(), child_facts);
    engine.stop().await;
}

// @scenario subagent-progress-facts@4c5493d263269965
// @scenario subagent-status-source-budget@5248b10e3ee7fcc3
// @scenario tool-result-batch-budget@5455124552e5b905
// @proves TL-19 TL-20 BL-26
// @scenario subagent-observation-boundaries@5ec92d735777397e
// @scenario subagent-observation-history@6d14912321e123ec
#[tokio::test]
async fn status_budget_preserves_failed_outcome_and_the_original_cursor() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let config = observation_config(&model);
    let report = LONG.repeat(360);
    let (session, child, turn) = completed_reader(&engine, &mut model, "status-budget", &config, &report).await;
    let (turn, summary) = inspect(&mut model, turn, "budget-summary", json!({"agent_id":child})).await;
    let item = &summary["latest_report"]["item_id"];
    let (turn, first) = inspect(&mut model, turn, "budget-first", json!({
        "agent_id":child,"view":"item","item_id":item,
    })).await;
    assert_eq!(first["has_more"], true);
    let prefix = first["text"].as_str().unwrap();
    let retry_args = json!({
        "agent_id":child,"view":"item","item_id":item,"cursor":first["next_cursor"],
    });
    turn.finish("Saved the first position");
    completed_parent(&engine, &session, 1).await;

    let mut tiny = config.clone();
    tiny["agent"]["context"] = json!({"tool_result_batch_limit":1});
    let turn = parent_followup(&engine, &mut model, &session, "tiny-batch", tiny).await;
    status_batch(turn, &[
        ("four-chars", retry_args.clone()),
        ("zero-chars", retry_args.clone()),
        ("missing-with-zero-budget", json!({"agent_id":child,"view":"item","item_id":"tool:missing"})),
    ]);
    let turn = model.next().await;
    let rows = engine.journal(&session, MAIN);
    for id in ["four-chars", "zero-chars"] {
        let ended = status_end(&rows, id);
        assert_eq!(ended["outcome"], "completed");
        assert_eq!(ended["text_result_policy"], "source_bounded");
        let message = &ended["message"];
        assert_eq!(message["content"], "");
        assert_eq!(message["system_reminders"][0]["kind"], "subagent_read_budget");
        assert_eq!(message["system_reminders"][0]["payload"], json!({"retry_arguments":retry_args}));
        let wire = model_tool_result(&turn.request, id);
        assert!(wire.split_once('>').unwrap().1.starts_with("</tool-result>"));
        assert!(wire.contains("No read position advanced"));
        assert!(!wire.contains("next_cursor"));
    }
    let failed = status_end(&rows, "missing-with-zero-budget");
    assert_eq!(failed["outcome"], "failed", "budget may not turn an item error into success");
    assert_eq!(failed["text_result_policy"], "source_bounded");
    assert_eq!(failed["message"]["outcome"], "failed");
    assert_eq!(failed["message"]["is_error"], true);
    assert_eq!(failed["message"]["content"], "");
    let notice = &failed["message"]["system_reminders"][0];
    assert_eq!(notice["kind"], "subagent_read_error");
    assert_eq!(notice["payload"]["code"], "item_not_found");
    assert!(notice["payload"].get("next_cursor").is_none());
    let wire = model_tool_result(&turn.request, "missing-with-zero-budget");
    assert!(wire.split_once('>').unwrap().1.starts_with("</tool-result>"));
    assert!(wire.contains("item_not_found"));
    turn.finish("Retry after renewing the budget");
    completed_parent(&engine, &session, 2).await;

    // The 1% single-call limit uses the configured default window, even with no window field.
    // A group of three shares 1,280 tokens as 427, 427, and 426, in declaration order.
    let mut percent = config;
    percent["agent"]["context"] = json!({"tool_result_limit":"1%","tool_result_batch_limit":"1%"});
    let turn = parent_followup(&engine, &mut model, &session, "percent-batch", percent).await;
    status_batch(turn, &[
        ("percent-one", retry_args.clone()),
        ("percent-two", retry_args.clone()),
        ("percent-three", retry_args.clone()),
    ]);
    let turn = model.next().await;
    for (id, share_chars) in [("percent-one", 1708), ("percent-two", 1708), ("percent-three", 1704)] {
        let rows = engine.journal(&session, MAIN);
        let ended = status_end(&rows, id);
        assert_eq!(ended["outcome"], "completed");
        assert_eq!(ended["text_result_policy"], "source_bounded", "{id}");
        let reminders = ended["message"]["system_reminders"].as_array();
        assert!(reminders.is_none_or(|notes| notes.iter().all(|note| {
            !matches!(note["kind"].as_str(), Some("tool_result_offloaded" | "tool_result_offload_failed"))
        })), "{id}: the source limits the page without an offload");
        let size = ended["message"]["content"].as_str().unwrap().chars().count();
        assert!((share_chars - 1..=share_chars).contains(&size), "{id} used {size} chars, share {share_chars}");
        let segment = result(&turn, id);
        assert_eq!(segment["run_id"], first["run_id"]);
        assert_eq!(segment["item_id"], item.clone());
        assert_eq!(segment["offset"], prefix.chars().count());
        assert_eq!(segment["has_more"], true);
        let count = segment["text"].as_str().unwrap().chars().count();
        let expected: String = json!({"content":report}).to_string().chars()
            .skip(prefix.chars().count()).take(count).collect();
        assert_eq!(segment["text"], expected);
    }
    turn.finish("Read from the same offset");
    completed_parent(&engine, &session, 3).await;
    engine.stop().await;
}

fn observation_config(model: &Responses) -> Value {
    let mut parent = model.model("status-parent", "status-parent");
    parent["context_window_tokens"] = json!(128000);
    json!({
        "agent":{"model_policy":{"model_id":"status-parent"},"tools":[TOOL,STATUS]},
        "models":[parent,model.model(CHILD, CHILD)],
        "subagents":[{"name":"worker","description":"Inspect committed facts",
            "model_policy":{"model_id":CHILD},"tools":[]}],
        "permission":{"preset":"workspace_default"},
    })
}

fn message(session: &str, request_id: &str, text: &str, config: &Value) -> Value {
    json!({
        "session_id":session,"request_id":request_id,
        "input":{"kind":"message","text":text},"config":config,
    })
}

async fn submit(engine: &Engine, session: &str, request_id: &str, text: &str, config: &Value) {
    let receipt = engine.post("/sessions/inputs/submit", message(session, request_id, text, config)).await;
    assert_eq!(receipt, json!({"request_id":request_id,"status":"accepted"}));
}

async fn create_and_submit(engine: &Engine, request_id: &str, config: &Value) -> String {
    let opened = engine.post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":request_id})).await;
    let session = opened["session_id"].as_str().unwrap().to_owned();
    submit(engine, &session, "initial", PARENT_SEED, config).await;
    session
}

async fn completed_reader(engine: &Engine, model: &mut Responses, case: &str, config: &Value, report: &str) -> (String, String, Turn) {
    let session = create_and_submit(engine, case, config).await;
    let turn = model.next().await;
    turn.dispatch(CALL, &json!({"template":"worker","task":"Report the committed work"}));
    let first = model.next().await;
    let second = model.next().await;
    let (child, parent) = if first.request["model"] == CHILD { (first, second) } else { (second, first) };
    assert_eq!(child.request["model"], CHILD);
    assert_eq!(parent.request["model"], "status-parent");
    let target = result(&parent, CALL)["agent_id"].as_str().unwrap().to_owned();
    child.finish(report);
    eventually("child terminal", || engine.journal(&session, &target).iter()
        .any(|row| row.kind == "run.ended").then_some(())).await;
    (session, target, parent)
}

async fn completed_parent(engine: &Engine, session: &str, count: usize) {
    eventually("parent terminal", || {
        let rows = engine.journal(session, MAIN);
        let ended: Vec<_> = rows.iter().filter(|row| row.kind == "run.ended").collect();
        if ended.len() == count {
            assert_eq!(ended.last().unwrap().content["outcome"], "completed");
            Some(())
        } else {
            None
        }
    }).await;
}

async fn parent_followup(engine: &Engine, model: &mut Responses, session: &str, id: &str, config: Value) -> Turn {
    submit(engine, session, id, "Continue reading the same record", &config).await;
    let turn = model.next().await;
    assert_eq!(turn.request["model"], "status-parent");
    turn
}

fn status_batch(turn: Turn, calls: &[(&str, Value)]) {
    let events = calls.iter().enumerate().map(|(index, (id, arguments))| event(
        "response.output_item.done", json!({"output_index":index,"item":{
            "type":"function_call","call_id":id,"name":STATUS,"arguments":arguments.to_string(),
        }}),
    )).collect();
    turn.respond(events);
}

fn status_end<'a>(rows: &'a [Fact], call: &str) -> &'a Value {
    &rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call)
        .expect("committed tool result").content
}

fn deliver_followup(engine: &Engine, session: &str, child: &str) {
    let probe = Connection::open_with_flags(engine._dir.path().join("dispatch.db"), OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    let action = ToolDeliveryAction::Resume(ChildResume {
        child_agent_id: child.into(), title: "Inspect the successor task".into(), body: "Inspect the successor task".into(),
        permission: ChildPermission::Inherit,
        update: ChildConfigUpdate { changed: Default::default(), removed: Vec::new(), workspace_fallback: None },
    });
    assert_eq!(probe.execute(
        "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind,
               content, source_principal, recorded_at, next_attempt_at, product_id)
         SELECT 'fixture-status-resume', session_id, agent_id, ?2, 'resume', ?3, source_principal,
                unixepoch('subsec'), unixepoch('subsec'), product_id FROM view_agent
         WHERE session_id=?1 AND agent_id=?4",
        params![session, child, serde_json::to_string(&action).unwrap(), MAIN],
    ).unwrap(), 1);
}
