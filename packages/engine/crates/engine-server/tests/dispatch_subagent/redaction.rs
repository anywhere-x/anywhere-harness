//! CF-30 / BL-28 / SA-04: end-to-end regression over real signed HTTP, Responses
//! HTTP, Local Device, public timeline/inbox snapshots, SubagentStatus/ListSubagents,
//! archive/restore and session fork.
//!
//! Verifies:
//! - parent's model receives raw unmasked `subagent_message` and `subagent_result` text;
//! - each agent masks model output on **its own** timeline only (SA-13; user ruling
//!   2026-12-23). A progress report is a message the child *handed to its parent*,
//!   so the parent's `queued_inputs` and consumed `inbox.message` card for
//!   `subagent_message` publish the delivered title and body verbatim — no mask,
//!   the same text the parent model reads. It is not the parent's model output,
//!   so the parent's `model_output_redaction` does not reach it either;
//! - a `subagent_result` is different: its card keeps the dispatch `title` and
//!   declares `content: ""`, because its public body is the child's masked final
//!   answer (`result_preview`), never the private result text;
//! - child's `result_preview`, `ListSubagents`, `SubagentStatus` (`summary`/`history`/`item`),
//!   and parent's `ListSubagents`/`SubagentStatus` tool cards all respect the child's own
//!   step CF-30 mask (even after the parent drops those terms from its own config);
//! - archive/restore and fork rebuild the identical safe public cards.

use super::*;

const LIST: &str = "ListSubagents";
const STATUS: &str = "SubagentStatus";
const SEND_PARENT: &str = "SendParentMessage";
const PARENT_MODEL: &str = "redaction-parent";
const CHILD_MODEL: &str = "redaction-child";
const CHILD_TERM: &str = "子青竹密词";
const CHILD_NUM_TERM: &str = "40917";
const FILE_BODY: &str = "plain-device-file-content";

fn structured_tool_result(turn: &Turn, id: &str) -> Value {
    let output = model_tool_result(&turn.request, id);
    let body = output
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .and_then(|rest| rest.strip_suffix("</tool-result>"))
        .unwrap_or_else(|| panic!("expected structured tool result for {id}: {output}"));
    serde_json::from_str(body)
        .unwrap_or_else(|err| panic!("invalid JSON tool result for {id}: {err}: {body}"))
}

fn child_call_with_text(turn: Turn, call_id: &str, name: &str, arguments: Value, text: &str) {
    let mut events = event("response.output_text.delta", json!({"delta": text}));
    events.push_str(&event("response.output_item.done", json!({
        "output_index": 1,
        "item": {
            "type": "function_call",
            "call_id": call_id,
            "name": name,
            "arguments": arguments.to_string(),
        }
    })));
    // Grep still takes an actual numeric argument, unlike Read's text range.
    events.push_str(&event("response.output_item.done", json!({
        "output_index": 2, "item": {"type":"function_call", "call_id":"child-search", "name":"Grep",
            "arguments":json!({"path": ".", "pattern":"absent", "head_limit":40917}).to_string()}
    })));
    turn.respond(events);
}

async fn run_tool(model: &mut Responses, parent: Turn, id: &str, name: &str, args: Value) -> (Turn, Value) {
    parent.tool(id, name, &args);
    let parent = model.next().await;
    assert_eq!(parent.request["model"], PARENT_MODEL);
    let value = structured_tool_result(&parent, id);
    (parent, value)
}

// CF-30 masks decoded numeric tokens. A timing fraction can coincidentally contain
// these digits, but strings (including embedded JSON) still require substring checks.
fn contains_child_number(value: &Value) -> bool {
    match value {
        Value::Number(n) => n.to_string() == CHILD_NUM_TERM,
        Value::String(s) => s.contains(CHILD_NUM_TERM),
        Value::Array(items) => items.iter().any(contains_child_number),
        Value::Object(fields) => fields.iter().any(|(key, v)| key.contains(CHILD_NUM_TERM) || contains_child_number(v)),
        _ => false,
    }
}

#[test]
fn child_number_matches_decoded_tokens_and_embedded_text() {
    assert!(!contains_child_number(&json!({"duration_ms": 2.1789073944091797})));
    Private::new("child prose", "file name").check("opening", &json!({
        "tool": {"duration_ms": 3.1261444091796875}
    }));
    assert!(contains_child_number(&json!({"arguments": [{"length": 40917}]})));
    assert!(contains_child_number(&json!({"text": "length:40917"})));
}

fn assert_no_child_terms(surface: &str, value: &Value) {
    let serialized = value.to_string();
    assert!(
        !serialized.contains(CHILD_TERM),
        "{surface} leaked child literal term `{CHILD_TERM}`: {serialized}"
    );
    assert!(
        !contains_child_number(value),
        "{surface} leaked child numeric term `{CHILD_NUM_TERM}`: {serialized}"
    );
}

/// What the parent's public surface must still withhold. Both deliveries
/// (progress report, final answer) now appear on it verbatim, and both contain
/// `CHILD_TERM`, so a whole-response scan for that term no longer separates
/// "leaked" from "published on purpose". Each needle below is the **raw** form
/// of text that is never a delivery — it is model output on the child's own
/// timeline:
///
/// - step-one prose, the device file name, the numeric argument. CF-30 still
///   owns the child's public surface, so the *masked* forms may appear (the
///   parent reads them back through `SubagentStatus`), and only the raw forms
///   must not. The final answer is not in this list: it reaches the parent as a
///   delivered message (SA-04), shown as sent; the directory's `result_preview`
///   is the one place that still shows it masked.
struct Private {
    raw: Vec<(&'static str, String)>,
}

impl Private {
    fn new(step1_text: &str, secret_file: &str) -> Self {
        Self {
            raw: vec![
                ("raw child step prose", step1_text.to_owned()),
                ("raw child device file", secret_file.to_owned()),
            ],
        }
    }

    /// A value is the **delivered** progress report, title and body as sent.
    fn is_report(value: &Value, mid_title: &str, mid_body: &str) -> bool {
        value["title"] == mid_title && value["content"] == mid_body
    }

    fn check(&self, surface: &str, value: &Value) {
        let serialized = value.to_string();
        assert!(
            !contains_child_number(value),
            "{surface} leaked child numeric term `{CHILD_NUM_TERM}`: {serialized}"
        );
        for (what, needle) in &self.raw {
            assert!(
                !serialized.contains(needle.as_str()),
                "{surface} leaked {what} `{needle}`: {serialized}"
            );
        }
    }
}

/// One `SubagentStatus` item, whole: the item view chunks its JSON text
/// (`item_chunk_chars`), so follow `next_cursor` until the item is complete.
async fn read_item(model: &mut Responses, parent: Turn, call: &str, child_id: &str, item_id: &str) -> (Turn, Value) {
    let mut turn = parent;
    let mut call = call.to_owned();
    let mut text = String::new();
    let mut cursor = Value::Null;
    for _ in 0..16 {
        let mut args = json!({"agent_id": child_id, "view": "item", "item_id": item_id});
        if !cursor.is_null() {
            args["cursor"] = cursor.clone();
        }
        let (next, chunk) = run_tool(model, turn, &call, STATUS, args).await;
        turn = next;
        assert_no_child_terms(&format!("SubagentStatus item({item_id}) chunk"), &chunk);
        text.push_str(chunk["text"].as_str().unwrap());
        if chunk["has_more"] == false {
            assert_eq!(chunk["total_chars"].as_u64(), Some(text.chars().count() as u64));
            let body = serde_json::from_str(&text)
                .unwrap_or_else(|err| panic!("item {item_id} is not one JSON document: {err}: {text}"));
            return (turn, body);
        }
        cursor = chunk["next_cursor"].clone();
        call.push_str("-next");
    }
    panic!("item {item_id} did not complete within 16 chunks");
}

/// A session timeline item is flat: the card's fields sit beside `kind` (the timeline
/// kind) and `item_id`. An inbox card's own `kind` is published as `message_kind`.
fn find_inbox_card<'a>(items: &'a [Value], message_kind: &str) -> &'a Value {
    items
        .iter()
        .find(|item| item["kind"] == "inbox.message" && item["message_kind"] == message_kind)
        .unwrap_or_else(|| panic!("missing inbox.message card for {message_kind}: {items:?}"))
}

// @proves CF-30 SA-04 SA-13 BL-28 V-03
#[tokio::test]
async fn subagent_public_surfaces_and_status_details_never_leak_child_terms_while_parent_model_gets_raw() {
    let (engine, device) = Engine::start_with_local_device().await;
    let secret_file = format!("{CHILD_TERM}.txt");
    std::fs::write(device.join(&secret_file), FILE_BODY).unwrap();

    let mut model = Responses::start().await;
    let parent_model = model.model(PARENT_MODEL, PARENT_MODEL);
    let child_model = model.model(CHILD_MODEL, CHILD_MODEL);
    let build_config = |redaction: Value| {
        json!({
            "agent": {
                "model_policy": {"model_id": PARENT_MODEL},
                "tools": [TOOL, LIST, STATUS],
            },
            "models": [parent_model.clone(), child_model.clone()],
            "subagents": [{
                "name": "worker",
                "description": "Read device file, notify parent, and finish",
                "model_policy": {"model_id": CHILD_MODEL},
                "tools": ["Read", "Grep", SEND_PARENT],
            }],
            "devices": {"list": [{"id": "fixture-device", "type": "local", "root": device}]},
            "workspaces": {
                "active": "fixture",
                "list": [{"id": "fixture", "device": "fixture-device", "path": device}],
            },
            "permission": {
                "preset": "workspace_default",
                "rules": [
                    {"tools": "Grep", "agents": "subagent", "decision": "allow"},
                    {"tools": "Read", "agents": "subagent", "decision": "allow"},
                    {"tools": SEND_PARENT, "agents": "subagent", "decision": "allow"},
                ],
            },
            "model_output_redaction": redaction,
        })
    };

    let initial_config = build_config(json!([CHILD_TERM, CHILD_NUM_TERM]));
    let session = engine.submit_first_message("subagent-redaction-e2e", initial_config).await;

    // 1. Parent Run 1 dispatches the child; the child freezes `[CHILD_TERM, CHILD_NUM_TERM]`.
    let parent_turn_1 = model.next().await;
    assert_eq!(parent_turn_1.request["model"], PARENT_MODEL);
    parent_turn_1.dispatch(
        CALL,
        &json!({
            "template": "worker",
            "task_title": CHILD_TITLE,
            "task": "Inspect the fixture file and report back",
        }),
    );

    let first = model.next().await;
    let second = model.next().await;
    let (parent_turn_2, child_turn_1) = if first.request["model"] == PARENT_MODEL {
        (first, second)
    } else {
        (second, first)
    };
    let child_id = structured_tool_result(&parent_turn_2, CALL)["agent_id"]
        .as_str()
        .expect("dispatched child agent_id")
        .to_owned();

    // 2. Child step 1: model text + Read and Grep calls whose path, range and numeric limit match CF-30 terms.
    let step1_text = format!("步骤一说明含{CHILD_TERM}完毕");
    child_call_with_text(
        child_turn_1,
        "child-read",
        "Read",
        json!({"path": secret_file, "range":"1,40917"}),
        &step1_text,
    );
    let child_turn_2 = model.next().await;
    assert_eq!(child_turn_2.request["model"], CHILD_MODEL);
    assert!(
        model_tool_result(&child_turn_2.request, "child-read").contains(FILE_BODY),
        "device must execute Read with the raw unmasked path"
    );

    // 3. Child step 2: SendParentMessage with child terms in both title and body.
    let mid_title = format!("中途标题{CHILD_TERM}");
    let mid_body = format!("中途汇报正文{CHILD_TERM}");
    child_turn_2.tool(
        "child-send-parent",
        SEND_PARENT,
        &json!({"title": mid_title, "body": mid_body}),
    );
    let child_turn_3 = model.next().await;
    assert_eq!(child_turn_3.request["model"], CHILD_MODEL);

    // 4. Child step 3: final answer containing the child term.
    let final_answer = format!("最终答复含{CHILD_TERM}收尾");
    let masked_final = "最终答复含[redacted]收尾";
    child_turn_3.finish(&final_answer);

    // Wait while parent_turn_2 is still held open so both child deliveries sit in parent's inbox.
    let (raw_msg, raw_res) = eventually("both child deliveries queued in parent inbox", || {
        let mut stmt = engine.db.prepare_cached(
            "SELECT kind, title, body, json(origin) FROM inbox
             WHERE session_id = ?1 AND agent_id = ?2
               AND kind IN ('subagent_message', 'subagent_result')
             ORDER BY arrival",
        ).unwrap();
        let rows: Vec<(String, String, String, String)> = stmt
            .query_map([&session, MAIN], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        if rows.len() == 2 {
            Some((rows[0].clone(), rows[1].clone()))
        } else {
            None
        }
    })
    .await;

    // Internal DB inbox keeps raw text for the parent model.
    assert_eq!(raw_msg.0, "subagent_message");
    assert_eq!(raw_msg.1, mid_title);
    assert_eq!(raw_msg.2, mid_body);
    assert_eq!(serde_json::from_str::<Value>(&raw_msg.3).unwrap(), json!({"agent_id": child_id}));
    assert_eq!(raw_res.0, "subagent_result");
    assert_eq!(raw_res.1, CHILD_TITLE);
    assert_eq!(raw_res.2, final_answer);
    assert_eq!(serde_json::from_str::<Value>(&raw_res.3).unwrap(), json!({"agent_id": child_id}));

    // 5. Public opening while both deliveries are still queued:
    //    - subagent directory preview uses the child's masked final answer card;
    //    - queued_inputs shows both deliveries verbatim, as the parent model reads them.
    // Each agent masks its own timeline. The parent's surface shows both
    // deliveries verbatim (their text contains the child term by design), so
    // the scan is for the child's own timeline text instead.
    let private = Private::new(&step1_text, &secret_file);
    let pending_opening = engine
        .post("/sessions/timeline/read", json!({"session_id": session}))
        .await;
    private.check("pending parent opening", &pending_opening);
    let subagents = pending_opening["snapshot"]["subagents"].as_array().unwrap();
    assert_eq!(subagents.len(), 1);
    assert_eq!(subagents[0]["agent_id"], child_id);
    assert_eq!(subagents[0]["result_preview"], masked_final);

    let queued = pending_opening["snapshot"]["queued_inputs"].as_array().unwrap();
    assert_eq!(queued.len(), 2, "expected queued subagent_message and subagent_result: {queued:?}");
    let queued_msg = queued.iter().find(|i| i["kind"] == "subagent_message").unwrap();
    assert_eq!(queued_msg["origin"], json!({"agent_id": child_id}));
    // SA-13: the delivered report, verbatim and unmasked — the same text the
    // parent model reads. Not empty, and not masked with anyone's rules.
    assert!(Private::is_report(queued_msg, &mid_title, &mid_body), "{}", queued_msg);
    // SA-04: the delivered result, verbatim and unmasked — the same text the
    // parent model reads, like the message above. Each agent masks model
    // output on its own timeline; a delivery is shown as delivered. The
    // directory's `result_preview` below is still the child's masked answer.
    let queued_res = queued.iter().find(|i| i["kind"] == "subagent_result").unwrap();
    assert_eq!(queued_res["origin"], json!({"agent_id": child_id}));
    assert_eq!(queued_res["title"], CHILD_TITLE);
    assert_eq!(queued_res["content"], final_answer);

    // 6. Drop CHILD_TERM and CHILD_NUM_TERM from the parent's own configuration before Run 2
    //    so every redaction below is proven to come from the child's step mask / producer
    //    declaration, never from masking with parent's current rules.
    let cleared_parent_config = build_config(Value::Null);
    let cfg_receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id": session,
                "request_id": "clear-parent-redaction",
                "input": {"kind": "config_update"},
                "config": cleared_parent_config,
            }),
        )
        .await;
    assert_eq!(cfg_receipt["status"], "accepted");

    // End parent Run 1 so Run 2 opens and drains [subagent_message, subagent_result, config_update].
    parent_turn_2.finish("Parent Run 1 completed");

    // 7. Parent Run 2 Step 1: parent model MUST receive raw unmasked text for both deliveries.
    let parent_run2_turn_1 = model.next().await;
    assert_eq!(parent_run2_turn_1.request["model"], PARENT_MODEL);
    let parent_wire = parent_run2_turn_1.request["input"].to_string();
    assert!(
        parent_wire.contains(&mid_title) && parent_wire.contains(&mid_body),
        "parent model must receive raw subagent_message title & body"
    );
    assert!(
        parent_wire.contains(&final_answer),
        "parent model must receive raw subagent_result body"
    );

    // 8. Parent calls ListSubagents and SubagentStatus (summary, history, item x 3) while parent's
    //    own `model_output_redaction` is null. None of them may leak child terms.
    let (turn, list_res) = run_tool(&mut model, parent_run2_turn_1, "call-list", LIST, json!({})).await;
    assert_no_child_terms("ListSubagents result", &list_res);
    assert_eq!(list_res["agents"][0]["latest_work"]["summary"], masked_final);

    let (turn, summary_res) = run_tool(
        &mut model, turn, "call-status-summary", STATUS, json!({"agent_id": child_id}),
    ).await;
    assert_no_child_terms("SubagentStatus summary", &summary_res);
    assert_eq!(summary_res["latest_report"]["preview"], masked_final);

    let (turn, history_res) = run_tool(
        &mut model, turn, "call-status-history", STATUS,
        json!({"agent_id": child_id, "view": "history"}),
    ).await;
    assert_no_child_terms("SubagentStatus history", &history_res);
    let step1_content_id = history_res["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "model.call.content" && item["step"] == 1)
        .expect("step 1 model.call.content in SubagentStatus history")["item_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (turn, content_body) = read_item(
        &mut model, turn, "call-status-item-content", &child_id, &step1_content_id,
    ).await;
    assert_eq!(content_body["content"], "步骤一说明含[redacted]完毕");

    let (turn, read_body) = read_item(
        &mut model, turn, "call-status-item-read", &child_id, "tool:child-read",
    ).await;
    assert_eq!(read_body["name"], "Read");
    assert_eq!(read_body["arguments"]["path"], "[redacted].txt");
    assert_eq!(read_body["arguments"]["range"], "1,[redacted]");
    let (turn, search_body) = read_item(
        &mut model, turn, "call-status-item-search", &child_id, "tool:child-search",
    ).await;
    // A number equal to a declared term is replaced like a string token (decoded-token rule).
    assert_eq!(search_body["arguments"]["head_limit"], "[redacted]");
    // The tool *result* is not model output: CF-29 owns it and the step mask leaves it alone.
    assert!(read_body["message"]["content"].as_str().unwrap().contains(FILE_BODY));

    let (turn, send_body) = read_item(
        &mut model, turn, "call-status-item-send", &child_id, "tool:child-send-parent",
    ).await;
    assert_eq!(send_body["name"], SEND_PARENT);
    assert_eq!(send_body["arguments"]["title"], "中途标题[redacted]");
    assert_eq!(send_body["arguments"]["body"], "中途汇报正文[redacted]");

    turn.finish("Parent Run 2 completed safely");

    // Wait for both parent Runs to finish.
    let parent_runs = eventually("both parent runs completed", || {
        let rows = engine.journal(&session, MAIN);
        let ended: Vec<String> = rows
            .iter()
            .filter(|r| r.kind == "run.ended")
            .filter_map(|r| r.content["outcome"].as_str().map(|_| r.seq))
            .filter_map(|seq| {
                engine.db.query_row(
                    "SELECT run_id FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq = ?3",
                    params![session, MAIN, seq],
                    |row| row.get::<_, String>(0),
                ).ok()
            })
            .collect();
        (ended.len() == 2).then_some(ended)
    })
    .await;
    let [parent_run_1, parent_run_2] = parent_runs.as_slice() else {
        panic!("expected two parent runs: {parent_runs:?}");
    };

    // Helper to assert every public timeline surface of a session (opening + Run 1 + Run 2).
    async fn verify_parent_public(
        engine: &Engine,
        sid: &str,
        child_id: &str,
        parent_run_1: &str,
        parent_run_2: &str,
        label: &str,
        mid_title: &str,
        mid_body: &str,
        final_answer: &str,
        private: &Private,
    ) -> (Value, Value) {
        let opening = engine
            .post("/sessions/timeline/read", json!({"session_id": sid, "expand_recent": 10}))
            .await;
        let run1 = engine
            .post("/sessions/timeline/read", json!({"session_id": sid, "run_id": parent_run_1}))
            .await;
        let run2 = engine
            .post("/sessions/timeline/read", json!({"session_id": sid, "run_id": parent_run_2}))
            .await;
        private.check(&format!("{label} opening"), &opening);
        private.check(&format!("{label} run1"), &run1);
        private.check(&format!("{label} run2"), &run2);

        let run2_items = run2["items"].as_array().unwrap();
        // SA-13: the consumed report card shows the delivered text, and every
        // rebuilt surface (online, restored, forked) shows the same. The child
        // term is in it by design: the parent's inbox card is a delivered
        // message, not the parent's model output.
        let msg_card = find_inbox_card(run2_items, "subagent_message");
        assert_eq!(msg_card["origin"], json!({"agent_id": child_id}));
        assert!(Private::is_report(msg_card, mid_title, mid_body), "{label}: {}", msg_card);

        // SA-04: the result card keeps the dispatch title and carries the
        // delivered answer verbatim, like the message card above. The child's
        // own timeline and the directory's `result_preview` stay masked.
        let res_card = find_inbox_card(run2_items, "subagent_result");
        assert_eq!(res_card["origin"], json!({"agent_id": child_id}));
        assert_eq!(res_card["title"], CHILD_TITLE);
        assert_eq!(res_card["content"], final_answer);

        // All parent SubagentStatus/ListSubagents tool cards must also be leak-free.
        for tool_id in [
            "tool:call-list",
            "tool:call-status-summary",
            "tool:call-status-history",
            "tool:call-status-item-content",
            "tool:call-status-item-read",
            "tool:call-status-item-send",
        ] {
            let card = run2_items
                .iter()
                .find(|item| item["item_id"] == tool_id)
                .unwrap_or_else(|| panic!("{label} missing parent tool card {tool_id}"));
            assert_no_child_terms(&format!("{label} {tool_id}"), card);
            assert!(
                card["message"]["content"].as_str().unwrap_or_default().contains("[redacted]"),
                "{label} {tool_id} should show masked child evidence: {card}"
            );
        }
        (opening, run2)
    }

    // 9. Verify online public surfaces (parent + child).
    let (online_opening, online_run2) = verify_parent_public(
        &engine, &session, &child_id, parent_run_1, parent_run_2, "online", &mid_title, &mid_body, &final_answer, &private,
    ).await;
    assert_eq!(online_opening["snapshot"]["subagents"][0]["result_preview"], masked_final);

    let child_opening = engine
        .post("/sessions/timeline/read", json!({"session_id": session, "agent_id": child_id, "expand_recent": 10}))
        .await;
    assert_no_child_terms("online child timeline", &child_opening);

    // 10. Verify rebuild equivalence across archive + restore (V-03).
    assert_eq!(
        engine.post("/sessions/archive", json!({"session_id": session, "request_id": "arch-redact"})).await["status"],
        "archived"
    );
    assert_eq!(
        engine.post("/sessions/restore", json!({"session_id": session, "request_id": "rest-redact"})).await["status"],
        "restored"
    );
    let (restored_opening, restored_run2) = verify_parent_public(
        &engine, &session, &child_id, parent_run_1, parent_run_2, "restored", &mid_title, &mid_body, &final_answer, &private,
    ).await;
    assert_eq!(restored_opening["snapshot"]["subagents"][0]["result_preview"], masked_final);
    assert_eq!(
        find_inbox_card(restored_run2["items"].as_array().unwrap(), "subagent_result")["content"],
        find_inbox_card(online_run2["items"].as_array().unwrap(), "subagent_result")["content"],
    );
    assert_eq!(
        find_inbox_card(restored_run2["items"].as_array().unwrap(), "subagent_message")["title"],
        find_inbox_card(online_run2["items"].as_array().unwrap(), "subagent_message")["title"],
    );
    let restored_child = engine
        .post("/sessions/timeline/read", json!({"session_id": session, "agent_id": child_id, "expand_recent": 10}))
        .await;
    assert_no_child_terms("restored child timeline", &restored_child);

    // 11. Verify rebuild equivalence across session fork (F-11/F-12, where no child view_timeline exists).
    let fork_checkpoint = restored_opening["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "run" && item["item_id"] == *parent_run_2)
        .and_then(|item| item["fork_checkpoint_id"].as_str())
        .expect("completed parent Run 2 publishes a fork checkpoint")
        .to_owned();
    let forked = engine
        .post(
            "/sessions/fork",
            json!({
                "session_id": session,
                "checkpoint_id": fork_checkpoint,
                "request_id": "fork-redact",
            }),
        )
        .await;
    assert_eq!(forked["status"], "created");
    let forked_session = forked["session_id"].as_str().unwrap().to_owned();
    let _ = verify_parent_public(
        &engine, &forked_session, &child_id, parent_run_1, parent_run_2, "forked", &mid_title, &mid_body, &final_answer, &private,
    ).await;

    engine.stop().await;
}
