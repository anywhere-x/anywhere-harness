use super::*;

pub(super) const MODE: &str = "tool-source-state";
const FIRST_CALL: &str = "fixture-state-first";
const SECOND_CALL: &str = "fixture-state-second";
const STATE_KEY: &str = "fixture.choose_fixture_value";
const FIRST_RESULT: &str = "Selection stored";
const SECOND_RESULT: &str = "Stored selection: amber";

fn selection() -> Value {
    json!({"value":"amber","version":1})
}

pub(super) fn tool_reply(params: &Value) -> Value {
    let state = params["_meta"].get("state");
    match (params["arguments"]["subject"].as_str(), state) {
        (Some("select"), Some(Value::Null)) => json!({
            "content":[{"type":"text","text":FIRST_RESULT}],
            "_meta":{"outcome":"completed","state":selection()},
        }),
        (Some("recall"), Some(state)) if *state == selection() => json!({
            "content":[{"type":"text","text":format!("Stored selection: {}", state["value"].as_str().unwrap())}],
        }),
        _ => json!({"isError":true,"content":[{"type":"text","text":"Unexpected tool state"}]}),
    }
}

pub(super) fn model_output(turn: usize) -> String {
    let (call_id, arguments) = match turn {
        1 => (FIRST_CALL, r#"{"subject":"select"}"#),
        2 => (SECOND_CALL, r#"{"subject":"recall"}"#),
        3 => return event("response.output_text.delta", json!({"delta":"Fixture finished"})),
        _ => panic!("unexpected fixture model turn {turn}"),
    };
    event(
        "response.output_item.done",
        json!({"output_index":0,"item":{"type":"function_call","call_id":call_id,
            "name":MODEL_TOOL,"arguments":arguments}}),
    )
}

// HTTP MCP preparation and state-dependent execution arm. Bash covers live output.
// @scenario tool-source-runtime@07f2e33ce74b337b
#[tokio::test]
async fn http_tool_sources_declare_failure_and_execute_with_committed_state() {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    let database = directory.path().join("engine.db");
    fs::write(
        directory.path().join("engine.json"),
        json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string(),
    ).unwrap();
    let engine = EngineProcess::start(directory.path(), &master).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":MODE})).await;
    let session = session["session_id"].as_str().unwrap();
    let source = |name: &str, mode: &str| json!({
        "name":name,"transport":"http","url":format!("{}/mcp?{mode}", fixture.origin),
        "headers":{"Authorization":seal(public_key, &fixture.credential)},
    });
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"tool-source-request",
        "input":{"kind":"message","text":"Select and recall a fixture value."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{}/v1?{MODE}",fixture.origin),"max_retries":0}],
            "permission":{"preset":"full_ask"},
            "mcps":[source("fixture", MODE),source("unavailable", "bad-list")],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"tool-source-request"}));

    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = timeout(LIMIT, async {
        loop {
            let rows = journal(&db, session);
            if rows.iter().any(|row| row.kind == "run.ended") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the fixture Run must reach its durable terminal result");
    let terminal = once(&rows, "run.ended");
    assert_eq!(terminal.data["outcome"], "completed");
    let resolved = once(&rows, "tools.resolved");
    assert_eq!(resolved.run, terminal.run);
    let sources = resolved.data["sources"].as_array().unwrap();
    let resolved_source = |name: &str| sources.iter().find(|source| source["name"] == name).unwrap();
    assert_eq!(sources.len(), 2);
    let ready = resolved_source("fixture");
    assert_eq!(ready["status"], "ok");
    assert_eq!(ready["tools"].as_array().unwrap().len(), 1);
    assert_eq!(ready["tools"][0]["name"], STATE_KEY);
    assert_eq!(ready["tools"][0]["input_schema"], schema());
    let unavailable = resolved_source("unavailable");
    assert_eq!(unavailable["status"], "failed");
    assert_eq!(unavailable["reason"], "mcp_unreachable");
    assert!(unavailable.get("tools").is_none());

    let ended: Vec<_> = rows.iter().filter(|row| row.kind == "tool.ended").collect();
    let [first, second] = ended.as_slice() else { panic!("expected two finished calls") };
    for (result, call_id, step, text) in [
        (*first, FIRST_CALL, 1, FIRST_RESULT),
        (*second, SECOND_CALL, 2, SECOND_RESULT),
    ] {
        assert_eq!(result.run, terminal.run);
        assert_eq!(result.step, Some(step));
        assert_eq!(result.data["call_id"], call_id);
        assert_eq!(result.data["outcome"], "completed");
        assert_eq!(result.data["message"]["content"], text);
    }
    assert_eq!(first.data["tool_state_update"], json!({(STATE_KEY):selection()}));
    assert!(second.data.get("tool_state_update").is_none());
    let (stored, producing_run, producing_step): (String, String, i64) = db.query_row(
        "SELECT value, updated_run, updated_step FROM view_tool_state \
         WHERE session_id=?1 AND agent_id='m' AND key=?2",
        (session, STATE_KEY),
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&stored).unwrap(), selection());
    assert_eq!((producing_run.as_str(), producing_step), (first.run.as_str(), 1));

    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(observed.methods.iter().filter(|method| method.as_str() == "tools/list").count(), 2);
        let [first, second] = observed.tool_params.as_slice() else { panic!("expected two HTTP tool calls") };
        for (params, call_id, subject, state) in [
            (first, FIRST_CALL, "select", Value::Null),
            (second, SECOND_CALL, "recall", selection()),
        ] {
            assert_eq!(params["name"], TOOL);
            assert_eq!(params["arguments"], json!({"subject":subject}));
            assert_eq!(params["_meta"]["run_id"], terminal.run);
            assert_eq!(params["_meta"]["call_id"], call_id);
            assert_eq!(params["_meta"].get("state"), Some(&state));
        }
        assert_eq!(observed.models.len(), 3);
        for request in &observed.models {
            let tools = request["tools"].as_array().unwrap();
            let declared = tools.iter().find(|tool| tool["name"] == MODEL_TOOL).unwrap();
            assert_eq!(declared["parameters"], schema());
            assert!(tools.iter().all(|tool| tool["name"] != "unavailable__choose_fixture_value"));
        }
        for (turn, call_id, text) in [(1, FIRST_CALL, FIRST_RESULT), (2, SECOND_CALL, SECOND_RESULT)] {
            let input = observed.models[turn]["input"].as_array().unwrap();
            let output = input.iter().find(|entry| entry["type"] == "function_call_output" && entry["call_id"] == call_id).unwrap();
            assert_eq!(output["output"].as_str().unwrap().split_once('>').unwrap().1, format!("{text}</tool-result>"));
        }
    }
    engine.stop().await;
}

// ── TL-31 / HK-04: schema diagnostics through the real dispatch path ──────
// @scenario tool-schema-diagnostics@08248fa1fc1ab2df
//
// Two regressions on the same synthetic business fixture as above. They cover
// the parts of the contract that run before `tools/call`: an invalid call is
// refused with every violation listed, a corrected call is the only one the
// server receives, and a `pre_tool` rewrite that fails validation is refused
// with the rewriter's identity and the same diagnostics.
//
// The first model turn yields missing, invalid and undecodable arguments.
// The correction must keep its original value through to the MCP server.
pub(super) const DIAGNOSTICS_MODE: &str = "tool-source-diagnostics";

pub(super) fn diagnostics_schema() -> Value {
    json!({
        "$defs": {"selection": {"type":"string", "anyOf":[{"const":"select"},{"const":"recall"}]}},
        "type":"object",
        "properties":{"subject":{"$ref":"#/$defs/selection"}},
        "required":["subject"],
        "additionalProperties":false,
    })
}
pub(super) const REWRITE_MODE: &str = "tool-source-rewrite";
pub(super) const DIAGNOSTICS_RESULT: &str = "Selection accepted";
const MISSING_CALL: &str = "fixture-diagnostics-missing";
const WRONG_TYPE_CALL: &str = "fixture-diagnostics-wrong-type";
const MALFORMED_CALL: &str = "fixture-diagnostics-malformed";
const CORRECTED_CALL: &str = "fixture-diagnostics-corrected";
const REWRITTEN_CALL: &str = "fixture-diagnostics-rewritten";
const UNDECLARED: &str = "fixture-undeclared-input";

/// What the model sends on each turn of the diagnostics script.
fn diagnostics_arguments(turn: usize) -> Option<&'static [(&'static str, &'static str)]> {
    match turn {
        1 => Some(&[
            // Breaks `required` (no `subject`) and `additionalProperties`.
            (MISSING_CALL, r#"{"undeclared":"fixture-undeclared-input"}"#),
            // The number fails the referenced type and branch, and the extra field is undeclared.
            (WRONG_TYPE_CALL, r#"{"subject":7,"undeclared":"fixture-undeclared-input"}"#),
            (MALFORMED_CALL, "{"),
        ]),
        // The correction after reading the refusals.
        2 => Some(&[(CORRECTED_CALL, r#"{"subject":"select"}"#)]),
        _ => None,
    }
}

/// One valid call on the first turn; a `pre_tool` handler rewrites it.
fn rewrite_arguments(turn: usize) -> Option<&'static [(&'static str, &'static str)]> {
    match turn {
        1 => Some(&[(REWRITTEN_CALL, r#"{"subject":"select"}"#)]),
        _ => None,
    }
}

pub(super) fn diagnostics_output(mode: &str, turn: usize) -> String {
    let calls = if mode == DIAGNOSTICS_MODE {
        diagnostics_arguments(turn)
    } else {
        rewrite_arguments(turn)
    };
    let Some(calls) = calls else {
        return event("response.output_text.delta", json!({"delta":"Fixture finished"}));
    };
    calls.iter().enumerate().map(|(index, (call_id, arguments))| {
        event("response.output_item.done", json!({"output_index":index,"item":{"type":"function_call",
            "call_id":call_id,"name":MODEL_TOOL,"arguments":arguments}}))
    }).collect()
}

/// The tool result as the model receives it, with the wrapper removed.
fn shown_output(request: &Value, call_id: &str) -> String {
    let output = request["input"].as_array().unwrap().iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .unwrap_or_else(|| panic!("model received no result for {call_id}")).to_owned();
    let inner = output.strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body)).and_then(|text| text.strip_suffix("</tool-result>"))
        .unwrap_or_else(|| panic!("unwrapped tool result for {call_id}: {output}"));
    inner.to_owned()
}

/// Start a fresh Engine on an isolated temp directory with the fixture MCP
/// source, and send one message whose config is completed by `extend`. The
/// temp directory travels with the connection so the database file outlives
/// the test; `public_key` is returned for sealing hook secrets.
async fn diagnostics_run(
    fixture: &Fixture,
    mode: &'static str,
    extend: impl FnOnce(Value, &str) -> Value,
) -> (EngineProcess, Connection, String, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    let database = directory.path().join("engine.db");
    fs::write(directory.path().join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(directory.path(), &master).await;
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap().to_owned();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":mode})).await;
    let session = session["session_id"].as_str().unwrap().to_owned();
    let config = extend(json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
            "base_url":format!("{}/v1?{mode}",fixture.origin),"max_retries":0}],
        "permission":{"preset":"full_ask"},
        "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{mode}",fixture.origin),
            "headers":{"Authorization":seal(&public_key, &fixture.credential)}}],
    }), &public_key);
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"diagnostics-request",
        "input":{"kind":"message","text":"Select a fixture value."},
        "config":config,
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"diagnostics-request"}));
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    (engine, db, session, directory)
}

/// Wait on the durable terminal fact rather than on a timed sleep.
async fn settled(db: &Connection, session: &str) -> Vec<Fact> {
    timeout(LIMIT, async {
        loop {
            let rows = journal(db, session);
            if rows.iter().any(|row| row.kind == "run.ended") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the diagnostics Run must reach its durable terminal result")
}

/// The `tool.ended` row of one call, with its durable fields checked.
fn refused(rows: &[Fact], call_id: &str) {
    assert!(!rows.iter().any(|row| row.kind == "tool.dispatched" && row.data["call_id"] == call_id),
        "{call_id} must not be dispatched");
    let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == call_id)
        .unwrap_or_else(|| panic!("{call_id} must end"));
    assert_eq!(ended.data["outcome"], "failed", "{call_id}: {}", ended.data);
    assert_eq!(ended.data["message"]["outcome"], "invalid_params", "{call_id}: {}", ended.data);
    assert!(ended.data.get("deny_basis").is_none(), "{call_id} is a schema refusal, not a hook denial");
}

/// The diagnostics the collector lists for a refused value: one line per
/// violation, each naming the parameter path and the schema keyword, and the
/// not-dispatched notice last. TL-31 requires every violation to be listed; it
/// does not fix their order or the correction wording, so this checks that
/// each expected `path: keyword:` names exactly one line and that no other
/// line is present.
fn assert_diagnostic_lines(output: &str, expected: &[(&str, &str)]) {
    let mut lines: Vec<&str> = output.lines().collect();
    let notice = lines.pop().expect("at least one line");
    assert_eq!(notice, "The tool was not dispatched.", "{output}");
    assert_eq!(lines.len(), expected.len(), "{output}");
    for (path, keyword) in expected {
        let prefix = format!("{path}: {keyword}: ");
        let matching = lines.iter().filter(|line| line.starts_with(&prefix)).count();
        assert_eq!(matching, 1, "exactly one line must start with {prefix:?}: {output}");
    }
}

pub(super) const DRAFT07_MODE: &str = "schema-draft07";
pub(super) const DEFAULT_DIALECT_MODE: &str = "schema-default-dialect";
const UNKNOWN_DIALECT_MODE: &str = "schema-unknown-dialect";
const MALFORMED_DIALECT_MODE: &str = "schema-malformed-dialect";
const NESTED_DIALECT_MODE: &str = "schema-nested-dialect";
const INVALID_TUPLE: &str = "draft07-invalid-tuple";
const VALID_TUPLE: &str = "draft07-valid-tuple";
const VALID_MODERN: &str = "default-valid-tuple";
const MODERN_TOOL: &str = "modern__choose_fixture_value";
const DRAFT07: &str = "http://json-schema.org/draft-07/schema#";
const DRAFT2020: &str = "https://json-schema.org/draft/2020-12/schema";

pub(super) fn dialect_schema(mode: &str) -> Option<Value> {
    let schema = match mode {
        DRAFT07_MODE => json!({
            "$schema": DRAFT07,
            "type": "object",
            "definitions": {"label":{"type":"string"}},
            "properties": {"tuple": {
                "type":"array",
                "items":[{"$ref":"#/definitions/label","const":"ignored sibling"},{"type":"integer"}],
                "additionalItems":{"type":"boolean"}
            }},
            "required":["tuple"]
        }),
        DEFAULT_DIALECT_MODE => json!({
            "type":"object",
            "$defs":{"label":{"type":"string"}},
            "properties":{"tuple":{
                "type":"array",
                "prefixItems":[{"$ref":"#/$defs/label","const":"modern"}],
                "items":{"type":"integer"}
            }},
            "required":["tuple"]
        }),
        UNKNOWN_DIALECT_MODE => json!({
            "$schema":"https://json-schema.org/draft/2019-09/schema","type":"object"
        }),
        MALFORMED_DIALECT_MODE => json!({"$schema":42,"type":"object"}),
        NESTED_DIALECT_MODE => json!({
            "$schema":DRAFT07,"type":"object",
            "properties":{"tuple":{"$schema":DRAFT2020,"type":"array"}}
        }),
        _ => return None,
    };
    Some(schema)
}

pub(super) fn dialect_output(turn: usize) -> String {
    let (id, name, arguments) = match turn {
        1 => (INVALID_TUPLE, MODEL_TOOL, json!({"tuple":["label","not an integer","not a boolean"]})),
        2 => (VALID_TUPLE, MODEL_TOOL, json!({"tuple":["label",7,true]})),
        3 => (VALID_MODERN, MODERN_TOOL, json!({"tuple":["modern",9]})),
        4 => return event("response.output_text.delta", json!({"delta":"Fixture finished"})),
        _ => panic!("unexpected dialect fixture model turn {turn}"),
    };
    event("response.output_item.done", json!({
        "output_index":0,
        "item":{"type":"function_call","call_id":id,"name":name,"arguments":arguments.to_string()}
    }))
}

// @scenario mcp-schema-dialects@2f713baef37b3d84
#[tokio::test]
async fn mcp_schema_dialects_control_preparation_and_dispatch() {
    let fixture = Fixture::start().await;
    let (engine, db, session, _directory) = diagnostics_run(&fixture, DRAFT07_MODE, |mut config, public_key| {
        let sources = config["mcps"].as_array_mut().unwrap();
        for (name, mode) in [
            ("modern", DEFAULT_DIALECT_MODE),
            ("unknown", UNKNOWN_DIALECT_MODE),
            ("malformed", MALFORMED_DIALECT_MODE),
            ("nested", NESTED_DIALECT_MODE),
        ] {
            sources.push(json!({
                "name":name,"transport":"http","url":format!("{}/mcp?{mode}",fixture.origin),
                "headers":{"Authorization":seal(public_key, &fixture.credential)}
            }));
        }
        config
    }).await;
    let rows = settled(&db, &session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    refused(&rows, INVALID_TUPLE);
    let resolved = once(&rows, "tools.resolved");
    let sources = resolved.data["sources"].as_array().unwrap();
    assert_eq!(sources.len(), 5);
    let source = |name: &str| sources.iter().find(|source| source["name"] == name).unwrap();
    for (name, mode) in [("fixture", DRAFT07_MODE), ("modern", DEFAULT_DIALECT_MODE)] {
        assert_eq!(source(name)["status"], "ok");
        assert_eq!(source(name)["tools"][0]["input_schema"], dialect_schema(mode).unwrap());
    }
    for name in ["unknown", "malformed", "nested"] {
        let failed = source(name);
        assert_eq!(failed["status"], "failed", "{name}: {failed}");
        assert_eq!(failed["reason"], "mcp_invalid_response", "{name}: {failed}");
        assert!(failed.get("tools").is_none());
    }
    {
        let observed = fixture.captures.lock().unwrap();
        let [initial, corrected, after_draft07, final_turn] = observed.models.as_slice() else {
            panic!("expected four model requests, saw {}", observed.models.len());
        };
        let declared = initial["tools"].as_array().unwrap();
        for (name, mode) in [(MODEL_TOOL, DRAFT07_MODE), (MODERN_TOOL, DEFAULT_DIALECT_MODE)] {
            let tool = declared.iter().find(|tool| tool["name"] == name).unwrap();
            assert_eq!(tool["parameters"], dialect_schema(mode).unwrap());
        }
        for name in ["unknown", "malformed", "nested"] {
            let excluded = format!("{name}__{TOOL}");
            assert!(declared.iter().all(|tool| tool["name"] != excluded));
        }
        assert_diagnostic_lines(&shown_output(corrected, INVALID_TUPLE), &[
            (r#"$["tuple"][1]"#, "type"),
            (r#"$["tuple"][2]"#, "type"),
        ]);
        assert_eq!(shown_output(after_draft07, VALID_TUPLE), DIAGNOSTICS_RESULT);
        assert_eq!(shown_output(final_turn, VALID_MODERN), DIAGNOSTICS_RESULT);
        let [legacy_call, modern_call] = observed.tool_params.as_slice() else {
            panic!("expected only the two valid HTTP tool calls");
        };
        for (call, id, arguments) in [
            (legacy_call, VALID_TUPLE, json!({"tuple":["label",7,true]})),
            (modern_call, VALID_MODERN, json!({"tuple":["modern",9]})),
        ] {
            assert_eq!(call["name"], TOOL);
            assert_eq!(call["_meta"]["call_id"], id);
            assert_eq!(call["arguments"], arguments);
        }
    }
    engine.stop().await;
}

// A call that breaks several schema constraints is refused before dispatch
// with every violation listed, and the corrected call is the only one the
// server receives.
// @proves TL-31
#[tokio::test]
async fn invalid_schema_arguments_are_refused_with_every_violation_before_dispatch() {
    let fixture = Fixture::start().await;
    let (engine, db, session, _directory) = diagnostics_run(&fixture, DIAGNOSTICS_MODE, |config, _| config).await;
    let rows = settled(&db, &session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    for call_id in [MISSING_CALL, WRONG_TYPE_CALL, MALFORMED_CALL] {
        refused(&rows, call_id);
    }
    let dispatched: Vec<_> = rows.iter().filter(|row| row.kind == "tool.dispatched").collect();
    assert_eq!(dispatched.len(), 1, "only the corrected call is dispatched");
    assert_eq!(dispatched[0].data["call_id"], CORRECTED_CALL);
    assert_eq!(dispatched[0].data["arguments_source"], "model_call");

    let observed = fixture.captures.lock().unwrap();
    // The server sees exactly the corrected call, with the model's value intact.
    let [params] = observed.tool_params.as_slice() else {
        panic!("expected exactly one HTTP tool call, saw {}", observed.tool_params.len());
    };
    assert_eq!(params["name"], TOOL);
    assert_eq!(params["arguments"], json!({"subject":"select"}));
    assert_eq!(params["_meta"]["call_id"], CORRECTED_CALL);
    assert_eq!(observed.methods.iter().filter(|method| method.as_str() == "tools/call").count(), 1);
    assert_eq!(observed.models.len(), 3, "invalid turn, corrected turn, final text");
    // Turn 2 carries the refusals. Turn 3 carries the result of the correction.
    let second = &observed.models[1];
    assert_diagnostic_lines(&shown_output(second, MISSING_CALL), &[
        ("$[*]", "additionalProperties"),
        ("$", "required"),
    ]);
    assert_diagnostic_lines(&shown_output(second, WRONG_TYPE_CALL), &[
        ("$[\"subject\"]", "type"),
        ("$[\"subject\"]", "anyOf"),
        ("$[*]", "additionalProperties"),
    ]);
    assert_eq!(shown_output(second, MALFORMED_CALL),
        "Expected tool arguments to be a JSON object\nThe tool was not dispatched.");
    for call_id in [MISSING_CALL, WRONG_TYPE_CALL] {
        let shown = shown_output(second, call_id);
        assert!(!shown.contains(UNDECLARED), "the undeclared property name is input and must not be echoed: {shown}");
    }
    assert_eq!(shown_output(&observed.models[2], CORRECTED_CALL), DIAGNOSTICS_RESULT);
    drop(observed);
    engine.stop().await;
}

// A `pre_tool` rewrite that breaks several constraints is refused as a hook
// denial that keeps the rewriter's identity and carries the same diagnostics.
// @proves HK-04 TL-31
#[tokio::test]
async fn a_pre_tool_rewrite_that_breaks_the_schema_is_refused_with_the_rewriter_named() {
    const REWRITER: &str = "sanitize";
    const HOOK_BEARER: &str = "synthetic-diagnostics-hook-bearer";
    const REWRITE: &str = r#"{"action":"rewrite","arguments":{"subject":7,"undeclared":"fixture-undeclared-input"}}"#;

    // A loopback hook that answers one callback with the rewrite. The Engine's
    // call and this reply are strictly ordered: nothing is written before the
    // request that asked for it.
    let hook = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_url = format!("http://{}/rewrite", hook.local_addr().unwrap());
    let asked = tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let (stream, _) = hook.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line.split_whitespace().take(2).collect::<Vec<_>>(), ["POST", "/rewrite"]);
        let mut length = 0usize;
        let mut authorization = None;
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" { break; }
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                } else if name.eq_ignore_ascii_case("authorization") {
                    authorization = Some(value.trim().to_owned());
                }
            }
        }
        assert!(
            authorization.is_some_and(|value| value == format!("Bearer {HOOK_BEARER}")),
            "the callback receives the declared Authorization header"
        );
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let mut stream = reader.into_inner();
        let reply = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{REWRITE}", REWRITE.len());
        stream.write_all(reply.as_bytes()).await.unwrap();
        body
    });

    let fixture = Fixture::start().await;
    let (engine, db, session, _directory) = diagnostics_run(&fixture, REWRITE_MODE, |mut config, public_key| {
        config["hooks"] = json!([{
            "id":REWRITER, "mode":"sync", "event":"pre_tool", "url":hook_url,
            "timeout_s":5.0, "on_failure":"deny",
            "headers":{"Authorization":seal(public_key, &format!("Bearer {HOOK_BEARER}"))},
        }]);
        config
    }).await;
    let rows = settled(&db, &session).await;
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    let hook_body = asked.await.unwrap();

    // HK-02: the callback names the call and carries the model's own arguments.
    assert_eq!(hook_body["event"], "pre_tool");
    assert_eq!(hook_body["session_id"], session);
    assert_eq!(hook_body["payload"]["call_id"], REWRITTEN_CALL);
    assert_eq!(hook_body["payload"]["arguments"], json!({"subject":"select"}));

    // HK-04: the rewritten arguments are what gets judged, and the refusal is
    // a `pre_tool` denial that names the rewriter.
    assert!(!rows.iter().any(|row| row.kind == "tool.dispatched"), "a refused rewrite is never dispatched");
    let ended = rows.iter().find(|row| row.kind == "tool.ended").expect("the rewritten call must end");
    assert_eq!(ended.data["call_id"], REWRITTEN_CALL);
    assert_eq!(ended.data["outcome"], "denied", "{}", ended.data);
    assert_eq!(ended.data["deny_basis"]["rewritten_by"], REWRITER);
    assert_eq!(ended.data["deny_basis"]["hooks"][0]["id"], REWRITER);
    assert_eq!(ended.data["deny_basis"]["hooks"][0]["decision"], "rewrite");
    // The model's own arguments stay in model.call (HK-04).
    let declared = &rows.iter().filter(|row| row.kind == "model.call").next().unwrap().data["message"]["tool_calls"][0]["arguments"];
    assert_eq!(declared, &json!({"subject":"select"}));

    // TL-31: the refusal says it comes from the rewrite and lists each
    // violation of the rewritten value with path and keyword.
    let shown = {
        let observed = fixture.captures.lock().unwrap();
        assert!(observed.tool_params.is_empty(), "the server must never be called for a refused rewrite");
        assert_eq!(observed.methods.iter().filter(|method| method.as_str() == "tools/call").count(), 0);
        assert_eq!(observed.models.len(), 2, "call turn, refusal turn");
        shown_output(&observed.models[1], REWRITTEN_CALL)
    };
    let prefix = "The product hook denied this operation: rewritten arguments are invalid: ";
    let diagnostics = shown.strip_prefix(prefix).unwrap_or_else(|| panic!("{shown}"));
    assert_diagnostic_lines(diagnostics, &[
        ("$[\"subject\"]", "type"),
        ("$[*]", "additionalProperties"),
    ]);
    assert!(!shown.contains(UNDECLARED), "the undeclared property name is input and must not be echoed: {shown}");
    engine.stop().await;
}
