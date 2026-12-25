//! Tool-result limits are interpreted from the step's effective configuration.
//! The real Engine is driven over the Responses HTTP adapter; the assertions
//! read committed journal rows and the exact tool text the model receives.

use super::{CALL, Fact, Engine, MAIN, PARENT_SEED, Responses, Turn, eventually, model_tool_result};
use serde_json::{Value, json};

const STATUS: &str = "SubagentStatus";
const CHILD: &str = "limits-child";
const PARENT: &str = "limits-parent";
const FOLLOW_UP: &str = "Continue reading the same record";
// Plain ASCII words only: no JSON escaping and no redaction marker, so one
// delivered character is exactly one delivered character.
const WORDS: &str = "alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima \
                     mike november oscar papa quebec romeo sierra tango uniform victor whiskey \
                     xray yankee zulu one two three four five six seven eight nine ten";

fn report() -> String {
    std::iter::repeat_n(WORDS, 4).collect::<Vec<_>>().join(" ")
}

/// Reconcile the three sides when a tool result is missing from a model request,
/// so one run tells fixture error apart from engine behaviour. Prints only
/// identifiers, item kinds and step numbers — never message bodies.
fn reconcile(engine: &Engine, session: &str, turn: &Turn, id: &str) -> ! {
    let input = turn.request["input"].as_array().cloned().unwrap_or_default();
    let mut kinds = std::collections::BTreeMap::<&str, usize>::new();
    let mut outputs = Vec::new();
    let mut calls = Vec::new();
    for part in &input {
        let kind = part["type"].as_str().unwrap_or("<none>");
        *kinds.entry(kind).or_default() += 1;
        if let Some(call) = part["call_id"].as_str() {
            (if kind == "function_call_output" { &mut outputs } else { &mut calls }).push(call.to_owned());
        }
    }
    let rows = engine.journal(session, MAIN);
    // source_key is `runtime:{run_id length}:{run_id}:{step}:{label}:{suffix}`.
    // The run id may itself contain ':', so cut it out by its declared length
    // before reading the step that follows it.
    let step_of = |row: &Fact| -> String {
        let Some(key) = row.key.as_deref().and_then(|key| key.strip_prefix("runtime:")) else {
            return "?".into();
        };
        let Some((length, rest)) = key.split_once(':') else {
            return "?".into();
        };
        match (length.parse::<usize>(), rest) {
            (Ok(length), rest) if rest.len() > length && rest[length..].starts_with(':') => {
                rest[length + 1..].split(':').next().unwrap_or("?").to_owned()
            }
            _ => "?".into(),
        }
    };
    let steps = |want: &str| -> Vec<String> {
        rows.iter()
            .filter(|row| row.kind == want)
            .map(|row| format!("{}@{}", row.content["call_id"].as_str().unwrap_or("<no id>"), step_of(row)))
            .collect()
    };
    panic!(
        "no model output for call `{id}`\n  request model: {:?}\n  request item kinds: {kinds:?}\n  request function_call ids: {calls:?}\n  request function_call_output ids: {outputs:?}\n  journal tool.dispatched (id@step): {:?}\n  journal tool.ended (id@step): {:?}\n  journal run.ended count: {}",
        turn.request["model"].as_str().unwrap_or("<none>"),
        steps("tool.dispatched"),
        steps("tool.ended"),
        rows.iter().filter(|row| row.kind == "run.ended").count(),
    )
}

fn structured(engine: &Engine, session: &str, turn: &Turn, id: &str) -> Value {
    let found = turn.request["input"]
        .as_array()
        .is_some_and(|input| input.iter().any(|part| part["type"] == "function_call_output" && part["call_id"] == id));
    if !found {
        reconcile(engine, session, turn, id);
    }
    let wire = model_tool_result(&turn.request, id);
    let body = wire
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .and_then(|rest| rest.strip_suffix("</tool-result>"))
        .unwrap_or_else(|| panic!("expected one structured result for {id}"));
    serde_json::from_str(body).unwrap_or_else(|_| panic!("expected structured result for {id}"))
}

async fn inspect(engine: &Engine, session: &str, model: &mut Responses, parent: Turn, id: &str, arguments: &Value) -> (Turn, Value) {
    parent.tool(id, STATUS, arguments);
    let parent = model.next().await;
    let value = structured(engine, session, &parent, id);
    (parent, value)
}

fn observation_config(model: &Responses) -> Value {
    json!({
        "agent":{"model_policy":{"model_id":PARENT}, "tools":["DispatchSubagent", STATUS]},
        "models":[model.model(PARENT, PARENT), model.model(CHILD, CHILD)],
        "permission":{"preset":"readonly"},
        "subagents":[{"name":"worker","description":"Report the committed work",
            "model_policy":{"model_id":CHILD},"tools":[]}],
    })
}

async fn submit_message(engine: &Engine, session: &str, id: &str, text: &str, config: &Value) {
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session,"request_id":id,
                "input":{"kind":"message","text":text},"config":config,
            }),
        )
        .await;
    assert_eq!(receipt, json!({"request_id":id,"status":"accepted"}));
}

/// Dispatch once, let the child finish with the report, and park the parent
/// with an open model request so every later request is the parent's.
async fn completed_reader(
    engine: &Engine,
    model: &mut Responses,
    case: &str,
    config: &Value,
    report: &str,
) -> (String, String, Turn) {
    let created = engine
        .post("/sessions/create", json!({"request_id":case,"main_agent_id":MAIN}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    submit_message(engine, &session, "initial", PARENT_SEED, config).await;
    model
        .next()
        .await
        .dispatch(CALL, &json!({"template":"worker","task":"Report the committed work"}));
    let first = model.next().await;
    let second = model.next().await;
    let (child, parent) = if first.request["model"] == CHILD {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(child.request["model"], CHILD);
    assert_eq!(parent.request["model"], PARENT);
    let target = structured(engine, &session, &parent, CALL)["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    child.finish(report);
    eventually("child terminal", || {
        engine
            .journal(&session, &target)
            .iter()
            .any(|row| row.kind == "run.ended")
            .then_some(())
    })
    .await;
    (session, target, parent)
}

/// Let the parent's open step finish and wait for its terminal row.
async fn close_turn(engine: &Engine, session: &str, turn: Turn, text: &str, runs: usize) {
    turn.finish(text);
    eventually("parent terminal", || {
        let rows = engine.journal(session, MAIN);
        let ended: Vec<_> = rows
            .iter()
            .filter(|row| row.kind == "run.ended")
            .collect();
        (ended.len() == runs).then(|| {
            assert_eq!(ended.last().unwrap().content["outcome"], "completed");
        })
    })
    .await;
}

/// A follow-up user message carrying this step's context configuration.
async fn followup(engine: &Engine, model: &mut Responses, session: &str, id: &str, context: Value) -> Turn {
    let mut config = observation_config(model);
    config["agent"]["context"] = context;
    let content = format!("{FOLLOW_UP} ({id})");
    submit_message(engine, session, id, &content, &config).await;
    let turn = model.next().await;
    assert_eq!(turn.request["model"], PARENT);
    let input = turn.request["input"].to_string();
    assert!(
        !input.contains("context_compaction_request"),
        "the fixture window must leave room for `{id}` to run without compaction"
    );
    assert!(
        input.contains(&content),
        "follow-up `{id}` was delivered but the next request is not its run"
    );
    turn
}

/// The committed `tool.ended` row of one status call.
fn ended<'a>(rows: &'a [Fact], call: &str) -> &'a Value {
    &rows
        .iter()
        .find(|row| row.kind == "tool.ended" && row.content["call_id"] == call)
        .unwrap_or_else(|| panic!("committed tool result for {call}"))
        .content
}

/// A source-bounded result carries no reminder of any kind: no full text was
/// kept elsewhere and nothing failed to be kept. Returns the body's length.
fn source_bounded_without_reminder(engine: &Engine, session: &str, call: &str) -> usize {
    let rows = engine.journal(session, MAIN);
    let row = ended(&rows, call);
    assert_eq!(row["outcome"], "completed", "{call}");
    assert_eq!(row["text_result_policy"], "source_bounded", "{call}");
    assert!(
        row["message"].get("system_reminders").is_none(),
        "{call} must carry no reminder: {}",
        row["message"]["system_reminders"]
    );
    row["message"]["content"].as_str().unwrap().chars().count()
}

fn chars(page: &Value) -> usize {
    page["text"].as_str().unwrap().chars().count()
}

// @scenario tool-result-limit-boundaries@aafd6a60a913c4fe
// @proves TL-19
#[tokio::test]
async fn limits_follow_the_effective_config_and_an_exact_fit_is_returned_unchanged() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let report = report();
    // Item pages contain a slice of the record's canonical JSON, not a
    // slice of the model message body alone.
    let record = json!({"content": report}).to_string();
    let total = record.chars().count();

    // ---------------------------------------------------------------- setup
    // The child's final report is the one `model.call.content` record. The
    // configuration is built before the reader takes the model mutably.
    let config = observation_config(&model);
    let (session, child, turn) =
        completed_reader(&engine, &mut model, "limits", &config, &report).await;
    let (turn, history) = inspect(
        &engine, &session, &mut model, turn, "locate", &json!({"agent_id":child,"view":"history"}),
    ).await;
    let item = history["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["kind"] == "model.call.content")
        .unwrap_or_else(|| panic!("the child's final report is a readable record"))
        ["item_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let item_args = json!({"agent_id":child,"view":"item","item_id":item});
    close_turn(&engine, &session, turn, "Located the record", 1).await;

    // ------------------------------------------- percentage of the window
    // The limit is floor(window * percent / 100) tokens, four characters each.
    // Windows that are not round multiples make the floor observable. The
    // one-token minimum needs a window so small that it also trips context
    // compaction before the tool is dispatched, so that bound is asserted
    // directly against the limit calculation in the unit test next to it
    // (`subagent_tools::list::text_limit`), not here.
    //
    // 22399 tokens at 1% is 223 tokens, or 892 characters. The effective
    // window leaves room for the existing history and tool declarations.
    let turn = followup(&engine, &mut model, &session, "percent-small", json!({
        "window":22399, "tool_result_limit":"1%",
    })).await;
    turn.tool("percent-small", STATUS, &item_args);
    let turn = model.next().await;
    let small = structured(&engine, &session, &turn, "percent-small");
    assert_eq!(small["has_more"], true);
    assert!(record.starts_with(small["text"].as_str().unwrap()));
    assert_eq!(source_bounded_without_reminder(&engine, &session, "percent-small"), 223 * 4);
    close_turn(&engine, &session, turn, "Read under the smaller window", 2).await;

    // Same percentage, a wider window: the allowance moves with the window.
    let turn = followup(&engine, &mut model, &session, "percent-wider", json!({
        "window":27499, "tool_result_limit":"1%",
    })).await;
    turn.tool("percent-wider", STATUS, &item_args);
    let turn = model.next().await;
    let wider = structured(&engine, &session, &turn, "percent-wider");
    assert_eq!(wider["has_more"], true);
    assert!(record.starts_with(wider["text"].as_str().unwrap()));
    assert_eq!(source_bounded_without_reminder(&engine, &session, "percent-wider"), 274 * 4);
    assert!(chars(&wider) > chars(&small), "the same percentage yields more under a wider window");
    close_turn(&engine, &session, turn, "Read under a wider window", 3).await;

    // Omission and an explicit 10% have identical results at the same window.
    let turn = followup(&engine, &mut model, &session, "default-limit", json!({"window":22399})).await;
    turn.tool("default-limit", STATUS, &item_args);
    let turn = model.next().await;
    let default = structured(&engine, &session, &turn, "default-limit");
    assert_eq!(default["has_more"], false);
    assert_eq!(default["text"].as_str().unwrap(), record);
    assert_eq!(default["total_chars"], total);
    let default_body_len = source_bounded_without_reminder(&engine, &session, "default-limit");
    close_turn(&engine, &session, turn, "Read with the default limit", 4).await;

    let turn = followup(&engine, &mut model, &session, "explicit-default", json!({
        "window":22399, "tool_result_limit":"10%",
    })).await;
    turn.tool("explicit-default", STATUS, &item_args);
    let turn = model.next().await;
    let explicit = structured(&engine, &session, &turn, "explicit-default");
    assert_eq!(explicit, default);
    assert_eq!(source_bounded_without_reminder(&engine, &session, "explicit-default"), default_body_len);
    close_turn(&engine, &session, turn, "Read with an explicit ten percent", 5).await;

    // A fixed count of 223 tokens gives the same allowance as the smaller
    // percentage case, regardless of the window selected for this step.
    let turn = followup(&engine, &mut model, &session, "fixed-limit", json!({
        "window":99999, "tool_result_limit":223,
    })).await;
    turn.tool("fixed-limit", STATUS, &item_args);
    let turn = model.next().await;
    let fixed = structured(&engine, &session, &turn, "fixed-limit");
    assert_eq!(fixed["text"].as_str().unwrap(), small["text"].as_str().unwrap());
    assert_eq!(source_bounded_without_reminder(&engine, &session, "fixed-limit"), 223 * 4);
    close_turn(&engine, &session, turn, "Read with a fixed token count", 6).await;

    // ------------------------------------------------ exactly at the limit
    // A cut page is its envelope followed by the delivered characters, and the
    // producer returns the largest page that fits. While the delivered count
    // keeps the same number of digits, one more delivered character makes the
    // page exactly one character longer, so the next whole-token allowance is
    // met by delivering exactly four more characters, never by leaving the
    // allowance short. The envelope depends on the run's own identifiers, so
    // the page is measured and nothing about its size is assumed.
    let measured = {
        let length = source_bounded_without_reminder(&engine, &session, "percent-small");
        assert_eq!(length, 223 * 4, "the cut page fills the 223-token allowance");
        chars(&small)
    };
    let tokens = 223 + 1;
    let expected = measured + 4;

    let turn = followup(&engine, &mut model, &session, "exact-limit", json!({
        "window":99999, "tool_result_limit":tokens,
    })).await;
    turn.tool("exact-limit", STATUS, &item_args);
    let turn = model.next().await;
    let exact = structured(&engine, &session, &turn, "exact-limit");
    let body = exact["text"].as_str().unwrap();
    assert_eq!(chars(&exact), expected, "the page fills its allowance exactly");
    assert!(record.starts_with(body));
    assert_eq!(exact["offset"], 0);
    assert_eq!(exact["total_chars"], total);
    assert_eq!(exact["has_more"], true);
    // Exactly at the limit nothing is cut, so no reminder of any kind rides
    // along: no kept full text, no notice that keeping it failed.
    assert_eq!(source_bounded_without_reminder(&engine, &session, "exact-limit"), tokens * 4);
    let rows = engine.journal(&session, MAIN);
    let committed = ended(&rows, "exact-limit")["message"]["content"]
        .as_str()
        .unwrap();
    assert_eq!(
        model_tool_result(&turn.request, "exact-limit").split_once('>').unwrap().1,
        format!("{committed}</tool-result>")
    );
    close_turn(&engine, &session, turn, "Read exactly at the limit", 7).await;
    engine.stop().await;
}
