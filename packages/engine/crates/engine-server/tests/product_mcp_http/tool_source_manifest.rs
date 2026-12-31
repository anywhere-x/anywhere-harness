use super::*;

const OTHER: &str = "fixture-manifest-other";
const JOURNAL: &str = "/v1/journal";
const CONTEXT: &str = "/v1/sessions/context";
const NEXT_TOOL: &str = "replacement__choose_fixture_value";

/// The complete public declaration of the fixture tool as the ordinary journal
/// carries it inline on the `tools.resolved` row. Adapter-private fields
/// (`annotations`, `detail`) and the failure `reason` are not part of it.
fn public_tool() -> Value {
    json!({
        "name":"fixture.choose_fixture_value","title":"Fixture selection","description":"Get a fixture selection",
        "read_only":true,"input_schema":schema(),
    })
}

/// Read exactly the journal row at `seq` through the ordinary `/v1/journal`.
/// `before_seq` is an exclusive upper bound, so `seq + 1` with `limit: 1` is the
/// narrowest window that addresses a committed row by its coordinate.
async fn row_at(engine: &EngineProcess, token: &str, session: &str, seq: i64) -> Value {
    let page = engine.post(JOURNAL, Some(token), json!({
        "session_id":session,"agent_id":"m","before_seq":seq + 1,"limit":1,
    })).await;
    let items = page["items"].as_array().expect("journal items");
    assert_eq!(items.len(), 1, "limit: 1 window holds exactly the addressed row");
    assert_eq!(items[0]["seq"], seq, "the row keeps its journal coordinate");
    items[0].clone()
}

/// The Store's `content_digest`: SHA-256 of the stored body, first 8 bytes as
/// lowercase hex. An injected fault must carry its matching digest so the
/// journal read exercises the intended failure rather than a corrupted row.
fn content_digest(content: &str) -> String {
    use sha2::Digest;

    Sha256::digest(content.as_bytes())[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) async fn model_reply(
    body: Value,
    captures: &Mutex<Captures>,
    turns: &Semaphore,
) -> Response<Full<Bytes>> {
    let turn = {
        let mut observed = captures.lock().unwrap();
        observed.models.push(body);
        observed.models.len()
    };
    // Coordinate sends and observations against actual model requests.
    if turn > 1 {
        timeout(LIMIT, turns.acquire()).await.unwrap().unwrap().forget();
    }
    let output = match turn {
        1 => model_call(CALL, MODEL_TOOL, r#"{"subject":"alpha"}"#),
        2 => model_call("fixture-boundary", "ListSubagents", "{}"),
        3 => model_call("fixture-restore-boundary", "ListSubagents", "{}"),
        4 => event("response.output_text.delta", json!({"delta":"Fixture finished"})),
        _ => panic!("unexpected model turn {turn}"),
    };
    response(StatusCode::OK, "text/event-stream", output + &event(
        "response.completed", json!({"response":{"status":"completed"}}),
    ))
}

pub(super) async fn delta_model_reply(
    body: Value,
    captures: &Mutex<Captures>,
    turns: &Semaphore,
) -> Response<Full<Bytes>> {
    let turn = {
        let mut observed = captures.lock().unwrap();
        observed.models.push(body);
        observed.models.len()
    };
    timeout(LIMIT, turns.acquire()).await.unwrap().unwrap().forget();
    let output = match turn {
        1 => model_call("fixture-delta-boundary", "ListSubagents", "{}"),
        2 => event("response.output_text.delta", json!({"delta":"Fixture finished"})),
        _ => panic!("unexpected model turn {turn}"),
    };
    response(StatusCode::OK, "text/event-stream", output + &event(
        "response.completed", json!({"response":{"status":"completed"}}),
    ))
}

fn model_call(call_id: &str, name: &str, arguments: &str) -> String {
    event("response.output_item.done", json!({
        "output_index":0,"item":{"type":"function_call","call_id":call_id,"name":name,"arguments":arguments},
    }))
}

fn discoveries(captures: &Captures) -> usize {
    captures.methods.iter().filter(|method| method.as_str() == "tools/list").count()
}

async fn model_request(fixture: &Fixture, turn: usize) -> Value {
    timeout(LIMIT, async {
        loop {
            if let Some(request) = fixture.captures.lock().unwrap().models.get(turn - 1).cloned() {
                break request;
            }
            sleep(Duration::from_millis(5)).await;
        }
    }).await.unwrap_or_else(|_| panic!("model request {turn} did not arrive"))
}

fn tools(request: &Value) -> Vec<&str> {
    request["tools"].as_array().unwrap().iter().map(|entry| entry["name"].as_str().unwrap()).collect()
}

async fn facts_through(db: &Connection, session: &str, kind: &str) -> Vec<Fact> {
    timeout(LIMIT, async {
        loop {
            let rows = journal(db, session);
            let seen = rows.iter().any(|row| row.kind == kind);
            let leased: bool = db.query_row("SELECT EXISTS (SELECT 1 FROM lease WHERE session_id=?1)", [session], |row| row.get(0)).unwrap();
            if seen && !leased { break rows; }
            assert!(kind == "run.ended" || !rows.iter().any(|row| row.kind == "run.ended"), "Run ended before {kind}");
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap_or_else(|_| panic!("waiting for committed {kind} and lease release"))
}

// @scenario mcp-declared-tools@de51b41ed636562f
#[tokio::test]
async fn declared_mcp_tools_are_committed_before_connecting() {
    let fixture = Fixture::start().await;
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
    let owner = engine.post("/v1/products", None, json!({"name":"Manifest owner","product_id":PRODUCT})).await;
    let token = jwt(owner["private_key_pem"].as_str().unwrap());
    let public_key = owner["transport_public_key_pem"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let declared = json!([{
        "name": TOOL,
        "title": "Product selection",
        "description": "Use the selection definition supplied by the product",
        "inputSchema": schema(),
        "outputSchema": {"type":"object","properties":{"selected":{"type":"string"}}},
        "annotations": {"readOnlyHint":true},
        "_meta": {"anywhere/input":{"protocol":"anywhere-v1","state_writes":["next_cursor"]}},
    }]);
    let mut conflicting_tool = declared[0].clone();
    conflicting_tool["name"] = json!("conflicting_route");
    conflicting_tool["inputSchema"]["properties"]["$device_id"] = json!({"type":"string"});
    let conflicting = json!([declared[0].clone(), conflicting_tool]);
    for (case, tool_list, device, stdio, call, expected_methods) in [
        ("empty", Some(json!([])), None, false, false, &[][..]),
        ("direct", Some(declared.clone()), None, false, false, &[][..]),
        ("fixed", Some(declared.clone()), Some("unavailable"), false, false, &[][..]),
        ("stdio-conflict", Some(conflicting), None, true, false, &[][..]),
        ("stdio", Some(declared.clone()), None, true, false, &[][..]),
        ("call", Some(declared.clone()), None, false, true, &["initialize", "notifications/initialized", "tools/call"][..]),
        ("discover", None, None, false, false, &["initialize", "notifications/initialized", "tools/list"][..]),
    ] {
        let mut source = if stdio {
            json!({"name":"fixture","transport":"stdio","command":["fixture-unused"]})
        } else {
            json!({"name":"fixture","transport":"http","url":format!("{}/mcp?{case}", fixture.origin),
                "headers":{"Authorization":seal(public_key,&fixture.credential)}})
        };
        if let Some(device) = device {
            source["device"] = json!(device);
        }
        if let Some(list) = &tool_list {
            source["tools"] = list.clone();
        }
        let session = engine.post("/sessions/create", Some(&token), json!({"request_id":case,"main_agent_id":"m"})).await;
        let session = session["session_id"].as_str().unwrap();
        let model_url = if call { format!("{}/v1", fixture.origin) } else { format!("{}/v1?compaction-catalogue", fixture.origin) };
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":"run","input":{"kind":"message","text":"Select a fixture value."},
            "config_patch":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["ListSubagents"]},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model_url,"max_retries":0}],
                "permission":{
                    "preset":"workspace_default",
                    "description":"Fixture permission for read-only tools",
                    "presence":"attended","attitude":"cautious",
                    "paths":{"write":{"allow":["@cwd"],"deny":[]},"read":{"deny":[]}},
                    "rules":[],
                },
                "mcps":[source],
            },
        })).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":"run"}), "{case}");
        let ended = facts_through(&db, session, "run.ended").await;
        assert_eq!(once(&ended, "run.ended").data["outcome"], "completed", "{case}");
        let resolved = once(&ended, "tools.resolved");
        let record = &resolved.data["sources"][0];
        if case == "stdio-conflict" {
            assert_eq!(record["status"], "failed", "{record}");
            assert_eq!(record["reason"], "mcp_parameter_conflict");
            let result = engine.post(CONTEXT, Some(&token), json!({"session_id":session,"agent_id":"m"})).await;
            let source = &result["mounts"]["mcps"][0];
            assert_eq!(source["status"], "failed");
            assert_eq!(source["transport"], "stdio");
            assert_eq!(source["reason"], "mcp_parameter_conflict");
            assert_eq!(source["tools"], json!([]));
            assert!(!ended.iter().any(|fact| fact.kind == "tool.dispatched"));
            let observed = std::mem::take(&mut *fixture.captures.lock().unwrap());
            assert!(observed.methods.is_empty());
            let model = observed.models.first().unwrap();
            assert_eq!(tools(model), ["ListSubagents"]);
            let notice = model["input"].as_array().unwrap().iter()
                .filter_map(|item| item["content"].as_str())
                .find(|content| content.contains("kind=\"tool_unavailable\""))
                .expect("the model sees a tool source failure notice");
            assert!(notice.contains("$device_id") && notice.contains("reserves")
                && notice.contains("device routing"), "{notice}");
            continue;
        }
        assert_eq!(record["status"], "ok", "{case}");
        if let Some(tool_list) = &tool_list {
            let input = ended.iter().find(|fact| fact.kind == "input.received" && fact.data["request_id"] == "run")
                .expect("configuring input fact");
            assert_eq!(input.data["config_patch"]["mcps"][0]["tools"], *tool_list, "{case}");
            assert_eq!(record["config_seq"], input.seq, "{case}");
            assert!(record.get("tools").is_none(), "{case}");
        }
        let public = row_at(&engine, &token, session, resolved.seq).await;
        let list = public["payload"]["sources"][0]["tools"].as_array().unwrap();
        let observed = std::mem::take(&mut *fixture.captures.lock().unwrap());
        assert_eq!(observed.methods, expected_methods, "{case}");
        let model = observed.models.first().unwrap();
        if case == "empty" {
            assert!(list.is_empty());
            assert_eq!(tools(model), ["ListSubagents"]);
        } else {
            let [tool] = list.as_slice() else { panic!("{case} should have one tool") };
            assert_eq!(tool["name"], "fixture.choose_fixture_value", "{case}");
            assert_eq!(tool["input_schema"], schema(), "{case}");
            assert_eq!(tool["read_only"], true, "{case}");
            let title = if tool_list.is_some() { "Product selection" } else { "Fixture selection" };
            assert_eq!(tool["title"], title, "{case}");
            assert_eq!(tools(model), ["ListSubagents", MODEL_TOOL], "{case}");
            let expected_description = if tool_list.is_some() {
                "Use the selection definition supplied by the product"
            } else {
                "Get a fixture selection"
            };
            assert_eq!(tool["description"], expected_description, "{case}");
            let model_tool = &model["tools"][1];
            let description = model_tool["description"].as_str().unwrap();
            let tag = if stdio { "[STDIO MCP]" } else { "[HTTP MCP]" };
            assert_eq!(description.strip_suffix(tag).map(str::trim_end), Some(expected_description), "{case}: {description}");
            let parameters = &model_tool["parameters"];
            if stdio {
                let mut business_schema = parameters.clone();
                let routing = business_schema["properties"].as_object_mut().unwrap().remove("$device_id").unwrap();
                assert_eq!(routing["type"], "string", "{case}");
                assert!(routing.get("enum").is_none(), "{case}");
                let required = business_schema["required"].as_array_mut().unwrap();
                let original_count = required.len();
                required.retain(|field| field != "$device_id");
                assert_eq!(required.len() + 1, original_count, "{case}");
                assert_eq!(business_schema, schema(), "{case}");
            } else {
                assert_eq!(*parameters, schema(), "{case}");
            }
            let context = engine.post(CONTEXT, Some(&token), json!({
                "session_id":session,"agent_id":"m",
            })).await;
            assert_eq!(context["projection_status"], "available", "{case}");
            assert_eq!(context["wire"]["request"]["tools"], model["tools"], "{case}");
            let mounts = &context["mounts"];
            assert_eq!(mounts["agent_name"], "m");
            assert_eq!(mounts["builtins"][0]["name"], "ListSubagents");
            assert!(mounts["permission"]["rules"].is_array());
            let service = &mounts["mcps"][0];
            assert_eq!(service["transport"], if stdio { "stdio" } else { "http" });
            assert_eq!(service["status"], "ok");
            assert_eq!(service["tools"][0]["name"], TOOL);
            assert_eq!(service["tools"][0]["input_schema"], schema());
            let expected = if tool_list.is_some() { &declared[0]["outputSchema"] } else { &Value::Null };
            assert_eq!(service["tools"][0].get("output_schema"), Some(expected));
            assert!(!mounts.to_string().contains("Authorization"));
            assert!(!mounts.to_string().contains("anywhere/input"));
            assert!(!model["tools"].to_string().contains("outputSchema"));
        }
        if call {
            assert_eq!(observed.tool_params.len(), 1);
            assert_eq!(observed.tool_params[0]["name"], TOOL);
            assert_eq!(observed.tool_params[0]["arguments"], json!({"subject":"alpha"}));
            assert!(observed.models.len() > 1);

            let archived = engine.post("/sessions/archive", Some(&token), json!({
                "session_id":session,"request_id":"archive-declared-tools",
            })).await;
            assert_eq!(archived["status"], "archived");
            let restored = engine.post("/sessions/restore", Some(&token), json!({
                "session_id":session,"request_id":"restore-declared-tools",
            })).await;
            assert_eq!(restored["status"], "restored");
            assert_eq!(row_at(&engine, &token, session, resolved.seq).await, public);

            let timeline = engine.post("/sessions/timeline/read", Some(&token), json!({
                "session_id":session,
            })).await;
            let checkpoint = timeline["items"].as_array().unwrap().iter().find(|item| {
                item["kind"] == "checkpoint" && item["checkpoint_actions"].as_array()
                    .is_some_and(|actions| actions.contains(&json!("fork")))
            }).expect("completed Run fork checkpoint");
            let forked = engine.post("/sessions/fork", Some(&token), json!({
                "session_id":session,"request_id":"fork-declared-tools",
                "checkpoint_id":checkpoint["checkpoint_id"],
            })).await;
            assert_eq!(forked["status"], "created");
            let fork = forked["session_id"].as_str().unwrap();
            assert_ne!(fork, session);
            let copied = row_at(&engine, &token, fork, resolved.seq).await;
            assert_eq!(copied["payload"], public["payload"]);
        }
    }
    engine.stop().await;
}

// @proves TS-03
#[tokio::test]
async fn declared_mcp_tools_follow_their_effective_config_source() {
    let fixture = Fixture::start().await;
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
    let owner = engine.post("/v1/products", None, json!({"name":"Manifest owner","product_id":PRODUCT})).await;
    let token = jwt(owner["private_key_pem"].as_str().unwrap());
    let created = engine.post("/sessions/create", Some(&token), json!({
        "request_id":"manifest-config-source","main_agent_id":"m",
    })).await;
    let session = created["session_id"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let source = |description| json!({
        "name":"fixture","transport":"http","url":format!("{}/mcp", fixture.origin),
        "tools":[{"name":TOOL,"description":description,"inputSchema":schema()}],
    });
    let original = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["ListSubagents"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
            "base_url":format!("{}/v1?compaction-catalogue", fixture.origin),"max_retries":0}],
        "permission":{
            "preset":"workspace_default","description":"Fixture permission",
            "presence":"attended","attitude":"cautious",
            "paths":{"write":{"allow":["@cwd"],"deny":[]},"read":{"deny":[]}},"rules":[],
        },
        "mcps":[source("Declared tool")],
    });
    let mut after = 0;
    let mut source_seq = 0;
    let mut restored_source_seq = 0;
    let mut replacement_run = String::new();
    let mut observed_origins = Vec::new();
    let mut session = session.to_owned();
    for (request_id, patch, description) in [
        ("declare-tools", original, Some("Declared tool")),
        ("change-prompt", json!({"agent":{"system_prompt":"New fixture system prompt"}}), Some("Declared tool")),
        ("after-restore", json!({"agent":{"system_prompt":"Restored fixture system prompt"}}), Some("Declared tool")),
        ("replace-tools", json!({"mcps":[source("Replacement tool")]}), Some("Replacement tool")),
        ("remove-tools", json!({"remove":["/mcps"]}), None),
        ("after-rewind", json!({"agent":{"system_prompt":"Rewound fixture system prompt"}}), Some("Declared tool")),
        ("after-fork", json!({"agent":{"system_prompt":"Forked fixture system prompt"}}), Some("Declared tool")),
    ] {
        if request_id == "after-restore" {
            let archived = engine.post("/sessions/archive", Some(&token), json!({
                "session_id":session,"request_id":"archive-config-source",
            })).await;
            assert_eq!(archived["status"], "archived");
            let restored = engine.post("/sessions/restore", Some(&token), json!({
                "session_id":session,"request_id":"restore-config-source",
            })).await;
            assert_eq!(restored["status"], "restored");
        }
        if request_id == "after-rewind" {
            let timeline = engine.post("/sessions/timeline/read", Some(&token), json!({
                "session_id":session,
            })).await;
            let checkpoint = timeline["items"].as_array().unwrap().iter()
                .find(|item| item["kind"] == "run" && item["run_id"] == replacement_run)
                .and_then(|item| item["rewind_checkpoint_id"].as_str()).expect("replacement Run rewind checkpoint");
            let rewound = engine.post("/sessions/rewind", Some(&token), json!({
                "session_id":session,"request_id":"rewind-config-source","checkpoint_id":checkpoint,
            })).await;
            assert_eq!(rewound["status"], "rewound");
            source_seq = restored_source_seq;
        }
        if request_id == "after-fork" {
            let timeline = engine.post("/sessions/timeline/read", Some(&token), json!({
                "session_id":session,
            })).await;
            let checkpoint = timeline["items"].as_array().unwrap().iter().find_map(|item| {
                let actions = item["checkpoint_actions"].as_array()?;
                (item["kind"] == "checkpoint" && actions.contains(&json!("fork")))
                    .then(|| item["checkpoint_id"].as_str()).flatten()
            }).expect("completed Run fork checkpoint");
            let forked = engine.post("/sessions/fork", Some(&token), json!({
                "session_id":session,"request_id":"fork-config-source","checkpoint_id":checkpoint,
            })).await;
            assert_eq!(forked["status"], "created");
            session = forked["session_id"].as_str().unwrap().to_owned();
            after = journal(&db, &session).last().unwrap().seq;
        }
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":request_id,
            "input":{"kind":"message","text":"Continue the fixture run."},"config_patch":patch,
        })).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":request_id}));
        let rows = timeout(LIMIT, async {
            loop {
                let rows: Vec<_> = journal(&db, &session).into_iter()
                    .filter(|row| row.seq > after).collect();
                if rows.iter().any(|row| row.kind == "run.ended") {
                    break rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("fixture execution reached its durable terminal record");
        let ended = once(&rows, "run.ended");
        assert_eq!(ended.data["outcome"], "completed");
        after = ended.seq;
        let input = rows.iter().find(|row| row.kind == "input.received" && row.data["request_id"] == request_id)
            .expect("configuring input fact");
        if patch.get("mcps").is_some() {
            source_seq = input.seq;
        }
        if request_id == "declare-tools" {
            restored_source_seq = source_seq;
        }
        if request_id == "replace-tools" {
            replacement_run = ended.run.clone();
        }
        if patch.get("agent").is_some() && request_id != "declare-tools" {
            assert_ne!(input.seq, source_seq);
            assert_eq!(input.data["config_patch"], patch);
        }
        if let Some(description) = description {
            let resolved = once(&rows, "tools.resolved");
            let source = &resolved.data["sources"][0];
            observed_origins.push((request_id, source["config_seq"].as_i64(), source.get("tools").is_some(), source_seq));
            let public = row_at(&engine, &token, &session, resolved.seq).await;
            assert_eq!(public["payload"]["sources"][0]["tools"][0]["description"], description);
        } else {
            let captured = fixture.captures.lock().unwrap();
            assert_eq!(tools(captured.models.last().unwrap()), ["ListSubagents"]);
        }
    }
    assert!(fixture.captures.lock().unwrap().methods.is_empty());
    engine.stop().await;
    for (request_id, recorded_seq, stored_inline, source_seq) in observed_origins {
        assert_eq!(recorded_seq, Some(source_seq), "{request_id}");
        assert!(!stored_inline, "{request_id}");
    }
}

// @scenario mcp-declared-tools-delta@c7fb0806a984967c
#[tokio::test]
async fn declared_mcp_tool_catalogue_changes_at_the_next_step_boundary() {
    let fixture = Fixture::start().await;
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
    let owner = engine.post("/v1/products", None, json!({"name":"Manifest owner","product_id":PRODUCT})).await;
    let token = jwt(owner["private_key_pem"].as_str().unwrap());
    let session = engine.post("/sessions/create", Some(&token), json!({
        "request_id":"manifest-config-delta","main_agent_id":"m",
    })).await;
    let session = session["session_id"].as_str().unwrap();
    let target = json!({"session_id":session,"agent_id":"m"});
    let source = |name, description, parameters| json!({
        "name":name,"transport":"http","url":format!("{}/mcp", fixture.origin),
        "tools":[{"name":TOOL,"description":description,"inputSchema":parameters}],
    });
    let unchanged = source("retained", "Retained declaration", schema());
    let updated_schema = json!({
        "type":"object","properties":{"updated":{"type":"integer"}},
        "required":["updated"],"additionalProperties":false,
    });
    let initial_config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["ListSubagents"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
            "base_url":format!("{}/v1?tool-manifest-delta", fixture.origin),"max_retries":0}],
        "permission":{
            "preset":"workspace_default","description":"Fixture permission",
            "presence":"attended","attitude":"cautious",
            "paths":{"write":{"allow":["@cwd"],"deny":[]},"read":{"deny":[]}},"rules":[],
        },
        "mcps":[source("fixture", "Original declaration", schema()),
            source("removed", "Removed declaration", schema()), unchanged],
    });
    let submit = |request_id, patch| json!({
        "session_id":session,"request_id":request_id,
        "input":{"kind":"message","text":"Continue the fixture run."},"config_patch":patch,
    });
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), submit("initial", initial_config)).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"initial"}));
    let first = model_request(&fixture, 1).await;
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let rows = journal(&db, session);
    let started = once(&rows, "run.started");
    let initial = once(&rows, "tools.resolved");
    let historical = row_at(&engine, &token, session, initial.seq).await;
    let initial_tool = |name| {
        historical["payload"]["sources"].as_array().unwrap().iter()
            .find(|entry| entry["name"] == name)
            .unwrap_or_else(|| panic!("missing initial source {name}"))["tools"][0].clone()
    };
    assert_eq!(initial_tool("fixture")["description"], "Original declaration");
    assert_eq!(initial_tool("removed")["description"], "Removed declaration");
    assert_eq!(initial_tool("retained")["description"], "Retained declaration");

    let patch = json!({"mcps":[source("fixture", "Updated declaration", updated_schema.clone()), unchanged]});
    let accepted = engine.post("/sessions/inputs/submit", Some(&token), submit("replace-remove", patch)).await;
    assert_eq!(accepted, json!({"status":"accepted","request_id":"replace-remove"}));
    let before = engine.post(CONTEXT, Some(&token), target.clone()).await;
    assert_eq!(before["wire"]["request"]["tools"], first["tools"]);
    fixture.manifest_turns.add_permits(1);

    let second = model_request(&fixture, 2).await;
    let context = engine.post(CONTEXT, Some(&token), target).await;
    assert_eq!(context["projection_status"], "available");
    assert_eq!(context["wire"]["request"]["tools"], second["tools"]);
    let active = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session})).await;
    let agent = &active["snapshot"]["agents"][0];
    assert_eq!(agent["run_id"], started.run);

    let model_tool = |request: &Value, name| {
        request["tools"].as_array().unwrap().iter()
            .find(|entry| entry["name"] == name)
            .unwrap_or_else(|| panic!("missing model tool {name}")).clone()
    };
    assert_eq!(model_tool(&second, "retained__choose_fixture_value"),
        model_tool(&first, "retained__choose_fixture_value"));
    assert!(tools(&first).contains(&"removed__choose_fixture_value"));
    assert!(!tools(&second).contains(&"removed__choose_fixture_value"));
    let changed = model_tool(&second, MODEL_TOOL);
    let active_sources: Vec<_> = agent["tool_sources"].as_array().unwrap().iter()
        .filter(|source| source["kind"] == "mcp").map(|source| &source["name"]).collect();
    let description = changed["description"].as_str().unwrap();
    assert_eq!(description.strip_suffix("[HTTP MCP]").map(str::trim_end), Some("Updated declaration"));
    assert_eq!(
        (&changed["parameters"], active_sources),
        (&updated_schema, vec![&json!("fixture"), &json!("retained")]),
        "the next model request replaces the declaration and the committed view drops the removed source",
    );

    let rows = journal(&db, session);
    assert_eq!(once(&rows, "run.started").run, started.run);
    let input = rows.iter().find(|row| row.kind == "input.received" && row.data["request_id"] == "replace-remove")
        .expect("configuring input applied in the original Run");
    assert_eq!(input.run, started.run);
    let delta: Vec<_> = rows.iter().filter(|row| row.kind == "tools.resolved" && row.seq > initial.seq).collect();
    let [delta] = delta.as_slice() else { panic!("expected exactly one tool catalogue delta") };
    assert_eq!(delta.run, started.run);
    assert!(delta.seq > input.seq);
    assert_eq!(initial.data["mode"], "initial");
    let delta = row_at(&engine, &token, session, delta.seq).await;
    assert_eq!(delta["payload"]["mode"], "delta");
    let delta_sources = delta["payload"]["sources"].as_array().unwrap();
    assert_eq!(delta_sources.len(), 2);
    let updated = delta_sources.iter().find(|source| source["name"] == "fixture").expect("updated source");
    assert_eq!(updated["status"], "ok");
    assert_eq!(updated["tools"][0]["description"], "Updated declaration");
    assert_eq!(updated["tools"][0]["input_schema"], updated_schema);
    assert!(delta_sources.contains(&json!({"kind":"mcp","name":"removed","status":"removed"})));
    assert_eq!(row_at(&engine, &token, session, initial.seq).await, historical);

    fixture.manifest_turns.add_permits(1);
    let terminal = facts_through(&db, session, "run.ended").await;
    assert_eq!(once(&terminal, "run.ended").run, started.run);
    assert_eq!(once(&terminal, "run.ended").data["outcome"], "completed");
    assert!(fixture.captures.lock().unwrap().methods.is_empty());
    engine.stop().await;
}

// @scenario tool-assembly-manifest@4b22332aa2963301
#[tokio::test]
async fn approved_dynamic_manifest_survives_restart_and_follows_the_next_step_boundary() {
    let fixture = Fixture::start().await;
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
    let owner = engine.post("/v1/products", None, json!({"name":"Manifest owner","product_id":PRODUCT})).await;
    let outsider = engine.post("/v1/products", None, json!({"name":"Manifest outsider","product_id":OTHER})).await;
    let token = jwt(owner["private_key_pem"].as_str().unwrap());
    let other = jwt_for(OTHER, outsider["private_key_pem"].as_str().unwrap());
    let initial_key = owner["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"request_id":"manifest-run","main_agent_id":"m"})).await;
    let foreign = engine.post("/sessions/create", Some(&other), json!({"request_id":"manifest-foreign","main_agent_id":"m"})).await;
    let session = session["session_id"].as_str().unwrap();
    let foreign = foreign["session_id"].as_str().unwrap();
    let target = json!({"session_id":session,"agent_id":"m"});
    let message = |request_id, text, source: &str, query: &str, transport_key: &str| json!({
        "session_id":session,"request_id":request_id,"input":{"kind":"message","text":text},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["ListSubagents"]},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{}/v1?tool-manifest", fixture.origin),"max_retries":0}],
            "permission":{"preset":"full_ask","rules":[{"tools":"fixture.choose_fixture_value","decision":"ask","reason":"Fixture approval"}]},
            "mcps":[{"name":source,"transport":"http","url":format!("{}/mcp?{query}",fixture.origin),
                "headers":{"Authorization":seal(transport_key,&fixture.credential)}}],
        },
    });
    let (status, admitted) = engine.post_with_status("/sessions/inputs/submit", Some(&token), message(
        "initial", "Select a fixture value.", "fixture", "tool-manifest-old", initial_key,
    )).await;
    assert_eq!(status, StatusCode::OK, "initial input rejected: {admitted}");
    assert_eq!(admitted, json!({"status":"accepted","request_id":"initial"}));
    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let parked = facts_through(&db, session, "approval.started").await;
    let approval = once(&parked, "approval.started");
    let original_run = once(&parked, "run.started").run.as_str();
    assert_eq!(approval.run, original_run);
    let approval_id = approval.data["block_id"].as_str().unwrap();
    assert_eq!(approval.data["reviewer"], "user");
    let action = &approval.data["action"];
    assert_eq!(action["name"], "fixture.choose_fixture_value");
    assert_eq!(action["title"], "Fixture selection");
    assert_eq!(action["arguments"], json!({"subject":"alpha"}));
    assert!(!parked.iter().any(|row| row.kind == "tool.dispatched"));
    let private = once(&parked, "tools.resolved");
    assert_eq!(private.run, original_run);
    assert_eq!(private.data["sources"][0]["detail"]["protocol"], "anywhere-v2");
    assert_eq!(private.data["sources"][0]["tools"][0]["annotations"]["x-fixture-private"], "adapter only");

    let initial = model_request(&fixture, 1).await;
    assert_eq!(tools(&initial), ["ListSubagents", MODEL_TOOL]);
    assert_eq!(initial["tools"][1]["parameters"], schema());
    let current = engine.post(CONTEXT, Some(&token), target.clone()).await;
    assert_eq!(current["projection_status"], "available");
    assert_eq!(current["wire"]["request"]["tools"], initial["tools"]);
    let page = engine.post(JOURNAL, Some(&token), target.clone()).await;
    let old_row = page["items"].as_array().unwrap().iter().find(|row| row["type"] == "tools.resolved").unwrap().clone();
    let old_seq = old_row["seq"].as_i64().unwrap();
    assert_eq!(old_row["run_id"], original_run);
    // The ordinary journal row is the complete public batch: every discovered
    // tool with its full `input_schema`, and no adapter-private field.
    assert_eq!(old_row["payload"], json!({"mode":"initial","sources":[{
        "name":"fixture","kind":"mcp","status":"ok","tools":[public_tool()],
    }]}));
    assert!(!old_row["payload"].to_string().contains("x-fixture-private"));
    assert!(!old_row["payload"].to_string().contains("anywhere-v2"));
    assert_eq!(old_row["payload"]["sources"][0]["tools"][0]["input_schema"], schema());
    // The same row read through the narrowest window addressed by its own seq.
    assert_eq!(row_at(&engine, &token, session, old_seq).await, old_row);
    let approval_query = json!({"session_id":session,"block_id":approval_id,"response":{"kind":"approval","decision":"approved"}});
    // A foreign product and a foreign session are both refused by the ordinary
    // journal read: the coordinate alone never grants access to the payload.
    let foreign_window = json!({"session_id":session,"agent_id":"m","before_seq":old_seq + 1,"limit":1});
    let (status, rejected) = engine.post_with_status(JOURNAL, Some(&other), foreign_window).await;
    assert_eq!((status, &rejected["error"]), (StatusCode::BAD_REQUEST, &json!("AGENT_NOT_FOUND")));
    let (status, rejected) = engine.post_with_status(JOURNAL, Some(&token), json!({
        "session_id":foreign,"agent_id":"m","before_seq":old_seq + 1,"limit":1,
    })).await;
    assert_eq!((status, &rejected["error"]), (StatusCode::BAD_REQUEST, &json!("AGENT_NOT_FOUND")));
    let (status, rejected) = engine.post_with_status("/sessions/blocks/respond", Some(&other), approval_query.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(rejected["error"]["code"], "SESSION_NOT_FOUND");
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(observed.methods, ["initialize", "notifications/initialized", "tools/list"]);
        assert!(observed.tool_params.is_empty());
    }

    engine.stop().await;
    let engine = EngineProcess::start(directory.path(), &master).await;
    let opening = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session})).await;
    assert_eq!(opening["snapshot"]["agents"][0]["run_id"], original_run);
    assert_eq!(journal(&db, session).len(), parked.len());
    assert_eq!(discoveries(&fixture.captures.lock().unwrap()), 1);
    let approved = engine.post("/sessions/blocks/respond", Some(&token), approval_query).await;
    assert_eq!(approved, json!({"status":"recorded","block_id":approval_id}));
    let waiting = facts_through(&db, session, "wait.started").await;
    for kind in ["approval.ended", "tool.dispatched", "wait.started"] {
        assert_eq!(once(&waiting, kind).run, original_run);
    }
    let dispatch = once(&waiting, "tool.dispatched");

    assert_eq!(dispatch.data, json!({"call_id":approval.data["call_id"],"block_id":approval.data["block_id"]}));
    let wait = once(&waiting, "wait.started");
    assert_eq!(wait.data["awaiting"], "external_result");
    assert_eq!(wait.data["block"], block());
    let wait_id = wait.data["block_id"].as_str().unwrap();
    // A second process restart exercises the durable external wait, without a
    // timer-based assertion about when it is safe to answer.
    engine.stop().await;
    let engine = EngineProcess::start(directory.path(), &master).await;
    let opening = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session})).await;
    assert_eq!(opening["snapshot"]["pending_blocks"][0]["block_id"], wait_id);
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(discoveries(&observed), 1);
        assert_eq!(observed.models.len(), 1);
        assert_eq!(observed.tool_params.len(), 1);
        let sent = &observed.tool_params[0];
        assert_eq!(sent["name"], TOOL);
        assert_eq!(sent["arguments"], action["arguments"]);
        assert_eq!(sent["_meta"]["run_id"], original_run);
        assert_eq!(sent["_meta"]["call_id"], CALL);
    }
    let settled = engine.post("/sessions/blocks/respond", Some(&token), json!({
        "session_id":session,"block_id":wait_id,
        "response":{"kind":"tool_result","outcome":"resolved","content":ANSWER},
    })).await;
    assert_eq!(settled, json!({"status":"recorded","block_id":wait_id}));
    let resumed = model_request(&fixture, 2).await;
    assert_eq!(resumed["tools"], initial["tools"], "ordered tool declarations from the original Run");
    assert!(resumed["input"].as_array().unwrap().iter().any(|entry|
        entry["type"] == "function_call_output" && entry["call_id"] == CALL && entry["output"].as_str().unwrap().split_once('>').unwrap().1 == format!("{ANSWER}</tool-result>")
    ));
    let current = engine.post(CONTEXT, Some(&token), target.clone()).await;
    assert_eq!(current["projection_status"], "available");
    assert_eq!(current["wire"]["request"]["tools"], resumed["tools"]);
    assert_eq!(discoveries(&fixture.captures.lock().unwrap()), 1);

    let transport = engine.http.get(format!("{}/v1/transport-key", engine.origin))
        .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
    let transport_key = transport["public_key_pem"].as_str().unwrap();
    let replacement_message = message(
        "change-source", "Use the replacement source.", "replacement", "tool-manifest-next", transport_key,
    );
    let (status, queued) = engine.post_with_status("/sessions/inputs/submit", Some(&token), replacement_message).await;
    assert_eq!(status, StatusCode::OK, "replacement input rejected: {queued}");
    assert_eq!(queued, json!({"status":"accepted","request_id":"change-source"}));
    let current = engine.post(CONTEXT, Some(&token), target.clone()).await;
    assert_eq!(current["wire"]["request"]["tools"], resumed["tools"], "queued config is not yet effective");
    assert_eq!(discoveries(&fixture.captures.lock().unwrap()), 1);
    fixture.manifest_turns.add_permits(1);
    let changed = model_request(&fixture, 3).await;
    assert_eq!(tools(&changed), ["ListSubagents", NEXT_TOOL]);
    assert_eq!(changed["tools"][0], resumed["tools"][0]);
    let current = engine.post(CONTEXT, Some(&token), target.clone()).await;
    assert_eq!(current["projection_status"], "available");
    assert_eq!(current["wire"]["request"]["tools"], changed["tools"]);
    let page = engine.post(JOURNAL, Some(&token), target.clone()).await;
    let items = page["items"].as_array().unwrap();
    let batches: Vec<_> = items.iter().filter(|row| row["type"] == "tools.resolved").collect();
    let [new_row, reread_old] = batches.as_slice() else { panic!("expected two source batches") };
    assert_eq!(*reread_old, &old_row);
    assert_eq!(new_row["run_id"], original_run);
    assert_eq!(new_row["payload"]["mode"], "delta");
    let sources = new_row["payload"]["sources"].as_array().unwrap();
    let [removed, added] = sources.as_slice() else { panic!("expected removal and replacement") };
    assert_eq!(removed, &json!({"name":"fixture","kind":"mcp","status":"removed"}));
    assert_eq!(added["name"], "replacement");
    let new_seq = new_row["seq"].as_i64().unwrap();
    assert!(new_seq > old_seq, "the replacement batch is committed after the original");
    // Both batches stay reachable at their own coordinates: the historical one
    // is unchanged after the source was replaced, and it still carries the full
    // declaration it was discovered with.
    let historical = row_at(&engine, &token, session, old_seq).await;
    assert_eq!(historical, old_row, "the historical batch is unchanged at its own coordinate");
    assert_eq!(historical["seq"], old_seq);
    assert_eq!(historical["run_id"], original_run);
    assert_eq!(historical["payload"], json!({
        "mode":"initial",
        "sources":[{"name":"fixture","kind":"mcp","status":"ok","tools":[public_tool()]}],
    }), "the historical batch still carries the full declaration it was discovered with");
    let replacement = row_at(&engine, &token, session, new_seq).await;
    assert_eq!(&replacement, *new_row);
    assert_eq!(added["tools"][0]["title"], "Replacement selection");
    assert_eq!(added["tools"][0]["input_schema"], schema());
    // A window that addresses a row of another type carries that row's own
    // payload, never a tool batch. The ordinary journal has no "row not found"
    // outcome of its own: a caller that overshoots the head simply pages from
    // the newest row, with the rest of the journal still reachable behind it.
    let non_target = items.iter().find(|row| row["type"] == "approval.started").unwrap()["seq"].as_i64().unwrap();
    let other_row = row_at(&engine, &token, session, non_target).await;
    assert_eq!(other_row["type"], "approval.started");
    assert!(other_row["payload"].get("sources").is_none());
    // A coordinate past the journal head pages from the newest committed row:
    // the ordinary journal has no "row not found" outcome of its own, a caller
    // that overshoots simply lands on the head instead of a fabricated batch.
    let head_seq = items[0]["seq"].as_i64().unwrap();
    let past_head = engine.post(JOURNAL, Some(&token), json!({
        "session_id":session,"agent_id":"m","before_seq":head_seq + 10_000,"limit":1,
    })).await;
    assert_eq!(past_head["items"][0]["seq"], head_seq);
    assert_eq!(past_head["page"]["has_more"], json!(true), "the rest of the journal is still reachable");
    let (status, rejected) = engine.post_with_status(JOURNAL, Some(&token), json!({
        "session_id":session,"agent_id":"m","before_seq":0,"limit":1,
    })).await;
    assert_eq!((status, &rejected["error"]), (StatusCode::BAD_REQUEST, &json!("INVALID_ARGUMENT")));

    // Exercise the Debug size limit and the context view's independence from the
    // source rows in this isolated database.
    // The ordinary journal verifies `content_digest` before projecting a row, so
    // every injected body is written together with its matching digest: the test
    // then exercises the size limit and a structurally incomplete catalogue.
    // Restore the exact stored bytes before releasing the in-flight model request.
    let fault_db = Connection::open(&database).unwrap();
    fault_db.busy_timeout(Duration::from_secs(1)).unwrap();
    let replace = |seq, content: &str| {
        let original: (String, String) = fault_db.query_row(
            "SELECT content, content_digest FROM journal WHERE session_id=?1 AND agent_id='m' AND seq=?2",
            rusqlite::params![session, seq], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let digest = content_digest(content);
        assert_eq!(fault_db.execute(
            "UPDATE journal SET content=?3, content_digest=?4 WHERE session_id=?1 AND agent_id='m' AND seq=?2",
            rusqlite::params![session, seq, content, digest],
        ).unwrap(), 1);
        original
    };
    // A stored body over the 1MiB public row limit keeps the row at its own
    // coordinate, with its Run and type, and replaces only the payload by the
    // `too_large` marker: the journal stays dense and paged, the oversized
    // declarations are simply not projected.
    let old_content = replace(old_seq, &"界".repeat(1_048_576 / 3 + 1));
    let oversized = row_at(&engine, &token, session, old_seq).await;
    assert_eq!(oversized["seq"], old_seq, "an oversized row keeps its coordinate");
    assert_eq!(oversized["type"], "tools.resolved");
    assert_eq!(oversized["run_id"], original_run);
    assert_eq!(oversized["payload"], json!({"status":"too_large"}));
    assert!(!oversized.to_string().contains("界"), "the oversized body is not projected");
    let head = engine.post(JOURNAL, Some(&token), target.clone()).await;
    let head_rows = head["items"].as_array().unwrap();
    assert!(
        head_rows.iter().any(|row| row["seq"] == old_seq && row["payload"] == json!({"status":"too_large"})),
        "the default page carries the oversized row by its marker instead of failing"
    );
    assert_eq!(
        head_rows.iter().filter(|row| row["type"] == "tools.resolved").count(),
        2,
        "the replacement batch is still projected alongside the oversized one"
    );
    assert!(head_rows.iter().any(|row| row == &replacement));
    let (old_content, old_digest) = old_content;
    replace(old_seq, &old_content);
    assert_eq!(row_at(&engine, &token, session, old_seq).await, old_row, "restored bytes restore the full payload");
    let new_content = replace(new_seq, "{}");
    let context = engine.post(CONTEXT, Some(&token), target.clone()).await;
    assert_eq!(context["projection_status"], "available");
    assert_eq!(context["wire"]["request"]["tools"], changed["tools"]);
    for field in ["rev", "entries", "background_messages"] {
        assert_eq!(context[field], current[field], "Context still returns {field}");
    }
    let (new_content, new_digest) = new_content;
    replace(new_seq, &new_content);
    // Both rows are back to the bytes the Run committed, digest included.
    let restored: (String, String) = fault_db.query_row(
        "SELECT content, content_digest FROM journal WHERE session_id=?1 AND agent_id='m' AND seq=?2",
        rusqlite::params![session, new_seq], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(restored, (new_content, new_digest));
    assert_eq!(old_digest, content_digest(&old_content), "the original digest matched the original bytes");

    let admitted = engine.post("/sessions/inputs/submit", Some(&token), message(
        "restore-source", "Use the original source again.", "fixture", "tool-manifest-next", transport_key,
    )).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"restore-source"}));
    fixture.manifest_turns.add_permits(1);
    let readded = model_request(&fixture, 4).await;
    assert_eq!(readded["tools"], initial["tools"]);
    let context = engine.post(CONTEXT, Some(&token), target).await;
    assert_eq!(context["projection_status"], "available");
    assert_eq!(context["wire"]["request"]["tools"], readded["tools"]);
    let rows = journal(&db, session);
    let restored = rows.iter().find(|row| row.kind == "tools.resolved" && row.seq > new_seq)
        .expect("the restored source has a committed delta");
    assert_eq!(restored.run, original_run);
    let restored = row_at(&engine, &token, session, restored.seq).await;
    assert_eq!(restored["payload"], json!({
        "mode":"delta",
        "sources":[
            {"name":"replacement","kind":"mcp","status":"removed"},
            {"name":"fixture","kind":"mcp","status":"ok","tools":[public_tool()]},
        ],
    }));
    fixture.manifest_turns.add_permits(1);
    let ended = facts_through(&db, session, "run.ended").await;
    assert_eq!(once(&ended, "run.started").run, original_run);
    let terminal = once(&ended, "run.ended");
    assert_eq!(terminal.run, original_run);
    assert_eq!(terminal.data["outcome"], "completed");
    assert_eq!(once(&ended, "wait.ended").run, original_run);
    assert_eq!(ended.iter().filter(|row| row.kind == "tool.dispatched" && row.data["call_id"] == CALL).count(), 1);
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(discoveries(&observed), 2, "only one discovery per configured source");
        assert_eq!(observed.tool_params.len(), 1);
        assert_eq!(observed.models.len(), 4);
    }
    engine.stop().await;
}
