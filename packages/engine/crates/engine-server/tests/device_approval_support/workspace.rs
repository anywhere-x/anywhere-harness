use super::*;

impl Model {
    async fn workspace_calls(&mut self, calls: &[(&str, &str, Value)]) {
        let turn = timeout(WAIT, self.turns.recv()).await.unwrap().unwrap();
        Self::answer_workspace_calls(turn, calls);
    }

    fn answer_workspace_calls(turn: ModelTurn, calls: &[(&str, &str, Value)]) {
        let mut events = String::new();
        for (index, (id, name, args)) in calls.iter().enumerate() {
            let event = json!({
                "type":"response.output_item.done", "output_index":index,
                "item":{"type":"function_call","call_id":id,"name":name,"arguments":args.to_string()},
            });
            events.push_str(&format!(
                "event: response.output_item.done\ndata: {event}\n\n"
            ));
        }
        events.push_str("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n");
        turn.reply.send(events).unwrap();
    }
}

fn ended<'a>(rows: &'a [Fact], id: &str) -> &'a Value {
    &rows
        .iter()
        .find(|row| row.kind == "tool.ended" && row.content["call_id"] == id)
        .unwrap_or_else(|| panic!("missing {id} result"))
        .content
}

async fn pending_approval(engine: &Engine, session: &str, id: &str) -> Value {
    timeout(WAIT, async {
        loop {
            let rows = engine.journal(session);
            if let Some(row) = rows
                .iter()
                .find(|row| row.kind == "approval.started" && row.content["call_id"] == id)
            {
                assert_eq!(row.content["reviewer"], "user");
                assert!(rows.iter().all(|fact| {
                    fact.kind != "tool.dispatched" || fact.content["call_id"] != id
                }));
                return row.content.clone();
            }
            if let Some(row) = rows
                .iter()
                .find(|row| row.kind == "tool.ended" && row.content["call_id"] == id)
            {
                panic!("tool settled before approval: {}", row.content);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("workspace approval opens")
}

struct WorkspaceFixture {
    _directory: tempfile::TempDir,
    root: std::path::PathBuf,
    device: Device,
    relay: Relay,
    engine: Engine,
}

impl WorkspaceFixture {
    async fn start() -> (Self, Value) {
        let directory = tempfile::tempdir().unwrap();
        let fixture = directory.path().canonicalize().unwrap();
        let root = fixture.join("workspace");
        fs::create_dir(&root).unwrap();
        let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
        let credential = fixture.join("credential.sha256");
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&credential)
            .unwrap();
        writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
        drop(file);
        let device = Device::start(&root, &credential).await;
        let relay = Relay::start(&device).await;
        let engine = Engine::start(&fixture).await;
        let sealed = encrypt(&engine.transport, token.as_str());
        let config = json!({
            "devices":{"list":[{"id":DEVICE_REF,"device_id":DEVICE_ID,"type":"http",
                "root":root,"base_url":relay.origin,"token":sealed}]},
            "permission":{"preset":"workspace_default"},
            "workspaces":{"active":"fixture","list":[{"id":"fixture","device":DEVICE_REF,"path":root}]},
        });
        (Self { _directory: directory, root, device, relay, engine }, config)
    }

    async fn stop(self) {
        self.engine.stop().await;
        self.device.stop().await;
    }
}

async fn send_config(engine: &Engine, session: &str, request: &str, config: &Value) {
    assert_eq!(engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":request,"input":{"kind":"message","text":"Fixture request"},"config":config,
    })).await, json!({"status":"accepted","request_id":request}));
}

async fn agent_snapshot(engine: &Engine, session: &str, request: &str) -> Value {
    let opening = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let snapshot = &opening["snapshot"];
    assert_eq!(snapshot["main_agent_id"], "m");
    let agent = snapshot["agents"]
        .as_array()
        .and_then(|agents| agents.iter().find(|agent| agent["agent_id"] == "m"))
        .expect("the opening snapshot includes the main agent");
    assert_eq!(agent["config_request_id"], request);
    agent.clone()
}

// @scenario workspace-active-not-in-list@db196b5da2340a31
// @scenario device-selection-edges@545a66fc5b0e86fd
#[tokio::test]
async fn refuses_an_active_workspace_outside_the_declared_list_at_ingress() {
    let (fixture, mut config) = WorkspaceFixture::start().await;
    let mut model = Model::start_for("Read").await;
    config["models"] = json!([{"id":"fixture","provider":"openai-responses","name":"fixture",
        "base_url":model.origin,"timeout_s":30,"max_retries":0}]);
    config["agent"] = json!({"name":"m","model_policy":{"model_id":"fixture"},"tools":["Read"]});
    let engine = &fixture.engine;
    let created = engine.post("/sessions/create", json!({"request_id":"invalid-active","main_agent_id":"m"})).await;
    let session = created["session_id"].as_str().unwrap();
    let count = |table: &str| -> i64 {
        engine.database.query_row(
            &format!("SELECT count(*) FROM {table} WHERE session_id = ?1"),
            [session],
            |row| row.get(0),
        ).unwrap()
    };
    let before = (count("inbox"), count("journal"));
    config["workspaces"]["active"] = json!("absent");
    let rejected = engine.client.post(format!("{}/sessions/inputs/submit", engine.origin))
        .bearer_auth(engine.bearer.as_str())
        .json(&json!({
            "session_id":session,"request_id":"same-request","input":{"kind":"message","text":"Fixture request"},"config":config,
        }))
        .send().await.unwrap();
    let status = rejected.status();
    let body: Value = rejected.json().await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "INVALID_CONFIG");
    assert!(body["error"]["message"].as_str().unwrap().starts_with("workspaces.active:"));
    assert_eq!((count("inbox"), count("journal")), before);

    config["workspaces"]["active"] = json!("fixture");
    send_config(engine, session, "same-request", &config).await;
    model.finish().await;
    engine.wait_for(session, "run.ended", false).await;
    fixture.stop().await;
}

// @scenario workspace-config-missing@62187b2bb9a3b940
// @scenario device-selection-edges@545a66fc5b0e86fd
#[tokio::test]
async fn missing_workspace_refuses_dispatch_before_and_after_a_real_view_rebuild() {
    let (fixture, mut selected) = WorkspaceFixture::start().await;
    let remembered = fixture.root.join("remembered");
    fs::create_dir(&remembered).unwrap();
    fs::write(remembered.join("marker.txt"), "selected workspace").unwrap();
    let mut model = Model::start_for("Read").await;
    selected["models"] = json!([{"id":"fixture","provider":"openai-responses","name":"fixture",
        "base_url":model.origin,"timeout_s":30,"max_retries":0}]);
    selected["agent"] = json!({"name":"m","model_policy":{"model_id":"fixture"},"tools":["Read", "List", "Bash"]});
    selected["workspaces"]["list"][0]["path"] = json!(remembered);

    for variant in ["no-section", "no-active", "empty-active"] {
        let session = fixture.engine.new_run(variant, &selected).await;
        model.workspace_calls(&[
            ("read-selected", "Read", json!({"path":"marker.txt"})),
        ]).await;
        model.finish().await;
        let rows = wait_for_tool_run(&fixture.engine, &session, "read-selected").await;
        assert_eq!(ended(&rows, "read-selected")["message"]["content"], "selected workspace");
        let agent = agent_snapshot(&fixture.engine, &session, "first").await;
        assert_eq!(agent["workspace"]["id"], "fixture");
        assert_eq!(agent["workspace"]["cwd"], json!(remembered));
        let operations = fixture.relay.take();
        assert!(observed(&operations).contains(&"file.read"));

        let mut missing = selected.clone();
        match variant {
            "no-section" => { missing.as_object_mut().unwrap().remove("workspaces"); }
            "no-active" => { missing["workspaces"].as_object_mut().unwrap().remove("active"); }
            "empty-active" => { missing["workspaces"]["active"] = json!(""); }
            _ => unreachable!(),
        }
        let mut denials = None;
        for (request, calls) in [
            ("missing", ["read-missing", "list-missing", "bash-missing"]),
            ("rebuilt", ["read-rebuilt", "list-rebuilt", "bash-rebuilt"]),
        ] {
            if request == "rebuilt" {
                let target = json!({"session_id": session, "request_id": "archive-workspace-fixture"});
                let archived = fixture.engine.post("/sessions/archive", target).await;
                assert_eq!(archived, json!({
                    "session_id": session, "request_id": "archive-workspace-fixture", "status": "archived",
                }));
                let hot_view: i64 = fixture.engine.database.query_row(
                    "SELECT count(*) FROM view_agent WHERE session_id = ?1", [&session], |row| row.get(0),
                ).unwrap();
                assert_eq!(hot_view, 0, "archive must retire the original view");
                let restored = fixture.engine.post("/sessions/restore", json!({
                    "session_id": session, "request_id": "restore-workspace-fixture",
                })).await;
                assert_eq!(restored, json!({
                    "session_id": session, "request_id": "restore-workspace-fixture", "status": "restored",
                }));
                let agent = agent_snapshot(&fixture.engine, &session, "missing").await;
                assert!(agent.get("workspace").is_none(), "restored {variant}");
            }
            send_config(&fixture.engine, &session, request, &missing).await;
            let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
            let agent = agent_snapshot(&fixture.engine, &session, "missing").await;
            assert!(agent.get("workspace").is_none(), "{variant} before tools");
            Model::answer_workspace_calls(turn, &[
                (calls[0], "Read", json!({"path":"marker.txt"})),
                (calls[1], "List", json!({})),
                (calls[2], "Bash", json!({"command":"printf fixture"})),
            ]);
            model.finish().await;
            let rows = wait_for_tool_run(&fixture.engine, &session, calls[2]).await;
            let agent = agent_snapshot(&fixture.engine, &session, "missing").await;
            assert!(rows.iter().any(|row| row.kind == "input.received"
                && row.content["request_id"] == request), "{variant} {request}");
            assert!(agent.get("workspace").is_none(), "{variant} {request}");
            assert!(!rows.iter().any(|row| matches!(row.kind.as_str(), "tool.dispatched" | "approval.started")
                && calls.iter().any(|call| row.content["call_id"] == *call)));
            let bases = calls.map(|call| {
                let result = ended(&rows, call);
                assert_eq!(result["outcome"], "denied", "{variant} {call}");
                let basis = &result["deny_basis"];
                assert_eq!(basis["source"], "device_binding", "{variant} {call}");
                assert_eq!(basis["code"], "NO_ACTIVE_WORKSPACE", "{variant} {call}");
                basis.clone()
            });
            if let Some(before) = &denials {
                assert_eq!(&bases, before, "{variant} after view rebuild");
            }
            denials = Some(bases);
            assert!(fixture.relay.take().is_empty(), "{variant} {request} contacted the old device");
        }
    }
    fixture.stop().await;
}

// @scenario project-workspace-permission-union@d3828e85a6a74a32
#[tokio::test]
async fn workspace_auto_authorizes_all_declared_roots_on_the_target_device() {
    const SECOND_REF: &str = "second-config-device";
    const SECOND_ID: &str = "second-fixture-file-device";
    let (fixture, mut config) = WorkspaceFixture::start().await;
    let parent = fixture.root.parent().unwrap();
    let workspace_b = parent.join("workspace-b");
    let workspace_c = parent.join("workspace-c");
    let workspace_d = parent.join("workspace-d");
    let outside = parent.join("outside");
    for directory in [&workspace_b, &workspace_c, &workspace_d, &outside] {
        fs::create_dir(directory).unwrap();
    }
    for root in [&fixture.root, &workspace_b, &workspace_c, &workspace_d] {
        fs::create_dir(root.join("blocked")).unwrap();
    }
    let second = Device::start_named(
        &workspace_c,
        &parent.join("credential.sha256"),
        SECOND_ID,
        None,
    )
    .await;
    let second_relay = Relay::start(&second).await;
    let mut model = Model::start().await;
    let sealed = config["devices"]["list"][0]["token"].clone();
    config["devices"]["list"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id":SECOND_REF,"device_id":SECOND_ID,"type":"http","root":workspace_c,
            "base_url":second_relay.origin,"token":sealed,
        }));
    config["workspaces"]["list"]
        .as_array_mut()
        .unwrap()
        .extend([
            json!({"id":"b","device":DEVICE_REF,"path":workspace_b}),
            json!({"id":"c","device":SECOND_REF,"path":workspace_c}),
            json!({"id":"d","device":SECOND_REF,"path":workspace_d}),
        ]);
    config["models"] = json!([{"id":"fixture","provider":"openai-responses","name":"fixture",
        "base_url":model.origin,"timeout_s":30,"max_retries":0}]);
    config["agent"] = json!({"name":"m","model_policy":{"model_id":"fixture"},"tools":["Write"]});
    // The preset also grants {tmp}; narrow the write allowance to isolate {workspace}
    // while keeping each fixture path in the temporary directory.
    config["permission"] = json!({
        "preset":"workspace_auto","description":"Allow writes within the declared workspaces",
        "paths":{"write":{"allow":["{workspace}"],"deny":["{workspace}/blocked"]}},
    });

    let engine = &fixture.engine;
    let locator = |device: &str, path: &Path| {
        format!(
            "file://{device}{}",
            path.display().to_string().replace(' ', "%20")
        )
    };
    for (request, active) in [("union-active", true), ("union-no-active", false)] {
        let mut allowed = Vec::new();
        if active {
            allowed.push((
                "relative-a",
                json!("relative-a.txt"),
                fixture.root.join("relative-a.txt"),
                DEVICE_ID,
            ));
            let absolute = workspace_b.join("absolute-b.txt");
            allowed.push(("absolute-b", json!(absolute), absolute, DEVICE_ID));
        } else {
            config["workspaces"]
                .as_object_mut()
                .unwrap()
                .remove("active");
            let path = workspace_b.join("without-active.txt");
            allowed.push((
                "locator-b",
                json!(locator(DEVICE_REF, &path)),
                path,
                DEVICE_ID,
            ));
        }
        for (call, root) in [("locator-c", &workspace_c), ("locator-d", &workspace_d)] {
            let path = root.join(format!("{request}.txt"));
            allowed.push((call, json!(locator(SECOND_REF, &path)), path, SECOND_ID));
        }
        let outside_path = outside.join(format!("{request}.txt"));
        let blocked_path = workspace_b.join("blocked").join(format!("{request}.txt"));
        let wrong_device_path = workspace_c.join(format!("{request}-wrong-device.txt"));
        let denied = [
            (
                "outside",
                json!(locator(DEVICE_REF, &outside_path)),
                outside_path,
            ),
            (
                "blocked-b",
                json!(locator(DEVICE_REF, &blocked_path)),
                blocked_path,
            ),
            (
                "wrong-device",
                json!(locator(DEVICE_REF, &wrong_device_path)),
                wrong_device_path,
            ),
        ];
        let calls: Vec<_> = allowed
            .iter()
            .map(|(call, argument, _, _)| (*call, argument))
            .chain(denied.iter().map(|(call, argument, _)| (*call, argument)))
            .map(|(call, path)| (call, "Write", json!({"path":path,"content":call})))
            .collect();

        let session = engine.new_run(request, &config).await;
        let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
        let before = agent_snapshot(engine, &session, "first").await;
        assert_eq!(before["permission"]["preset"], "workspace_auto");
        assert_eq!(before["permission"]["presence"], "unattended");
        if active {
            assert_eq!(before["workspace"]["id"], "fixture");
            assert_eq!(before["workspace"]["cwd"], json!(fixture.root));
        } else {
            assert!(before.get("workspace").is_none());
        }
        Model::answer_workspace_calls(turn, &calls);
        model.finish().await;
        let rows = wait_for_tool_run(engine, &session, "wrong-device").await;
        assert!(rows.iter().all(|row| row.kind != "approval.started"));
        let dispatched = |call: &str| {
            rows.iter()
                .find(|row| row.kind == "tool.dispatched" && row.content["call_id"] == call)
        };
        for (call, _, path, device_id) in &allowed {
            let result = ended(&rows, call);
            assert_eq!(result["outcome"], "completed", "{request} {call}: {result}");
            assert_eq!(
                dispatched(call).unwrap().content["allow_basis"]["source"],
                "path"
            );
            assert_eq!(result["file_change"]["device_id"], *device_id);
            assert_eq!(result["file_change"]["path"], json!(path));
            assert_eq!(fs::read_to_string(path).unwrap(), *call);
        }
        for (call, _, path) in &denied {
            let result = ended(&rows, call);
            assert_eq!(result["outcome"], "denied", "{request} {call}: {result}");
            assert!(dispatched(call).is_none(), "{request} {call}");
            assert!(!path.exists(), "{request} {call} wrote {}", path.display());
        }
        assert_eq!(ended(&rows, "blocked-b")["deny_basis"]["source"], "path");
        for (device_id, device, relay) in [
            (DEVICE_ID, &fixture.device, &fixture.relay),
            (SECOND_ID, &second, &second_relay),
        ] {
            let operations = relay.take();
            let writes: Vec<_> = operations
                .iter()
                .filter(|seen| seen.operation == "file.write")
                .collect();
            assert_eq!(
                writes.len(),
                allowed.iter().filter(|entry| entry.3 == device_id).count()
            );
            assert!(writes.iter().all(|seen| seen.authenticated
                && seen.runtime.as_deref() == Some(device.runtime.as_str())));
        }
        let after = agent_snapshot(engine, &session, "first").await;
        assert_eq!(after.get("workspace"), before.get("workspace"));
    }
    fixture.stop().await;
    second.stop().await;
}

// @scenario readonly-default-permission@5a998d1a0effd49d
#[tokio::test]
async fn list_uses_default_readonly_authority_until_the_product_explicitly_asks() {
    let (fixture, mut config) = WorkspaceFixture::start().await;
    fs::write(fixture.root.join("marker.txt"), "listed fixture").unwrap();
    let mut model = Model::start_for("List").await;
    config["models"] = json!([{"id":"fixture","provider":"openai-responses","name":"fixture",
        "base_url":model.origin,"timeout_s":30,"max_retries":0}]);
    config["agent"] = json!({"name":"m","model_policy":{"model_id":"fixture"},"tools":["List"]});
    let session = fixture.engine.new_run("readonly-default", &config).await;
    let default_permission = json!({
        "preset":"workspace_default","name":null,"presence":"attended","attitude":"cautious",
    });
    let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
    assert_eq!(agent_snapshot(&fixture.engine, &session, "first").await["permission"], default_permission);
    Model::answer_workspace_calls(turn, &[("default-list", "List", json!({}))]);
    model.finish().await;
    let rows = wait_for_tool_run(&fixture.engine, &session, "default-list").await;
    assert_eq!(fact(&rows, "tool.dispatched").content["call_id"], "default-list");
    assert_eq!(fact(&rows, "tool.dispatched").content["allow_basis"]["source"], "readonly");
    assert!(rows.iter().all(|row| row.kind != "approval.started"));
    let default_result = ended(&rows, "default-list");
    assert_eq!(default_result["outcome"], "completed");
    assert_eq!(default_result["message"]["content"], "f marker.txt");
    assert_eq!(agent_snapshot(&fixture.engine, &session, "first").await["permission"], default_permission);
    let operations = fixture.relay.take();
    assert_eq!(observed(&operations).iter().filter(|op| **op == "file.list").count(), 1);

    config["permission"] = json!({
        "preset":"workspace_default","name":"Fixture review",
        "rules":[{"tools":"List","agents":"*","match":{},"decision":"ask","reason":"Review this listing"}],
    });
    let explicit_permission = json!({
        "preset":"workspace_default","name":"Fixture review","presence":"attended","attitude":"cautious",
    });
    send_config(&fixture.engine, &session, "explicit-ask", &config).await;
    let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
    assert_eq!(agent_snapshot(&fixture.engine, &session, "explicit-ask").await["permission"], explicit_permission);
    Model::answer_workspace_calls(turn, &[("asked-list", "List", json!({}))]);
    let approval = pending_approval(&fixture.engine, &session, "asked-list").await;
    assert_eq!(approval["action"]["name"], "List");
    assert_eq!(approval["reason"]["source"], "rule");
    assert_eq!(approval["reason"]["decision"], "ask");
    assert_eq!(approval["reason"]["reason"], "Review this listing");
    let operations = fixture.relay.take();
    assert!(!observed(&operations).contains(&"file.list"));
    let block_id = approval["block_id"].as_str().unwrap();
    assert_eq!(fixture.engine.respond_to_approval(&session, block_id, "approved").await,
        (StatusCode::OK, json!({"status":"recorded","block_id":block_id})));
    model.finish().await;
    let rows = wait_for_tool_run(&fixture.engine, &session, "asked-list").await;
    let started = rows.iter().position(|row| row.kind == "approval.started"
        && row.content["block_id"] == approval["block_id"]).unwrap();
    let approved = rows.iter().position(|row| row.kind == "approval.ended"
        && row.content["block_id"] == approval["block_id"]).unwrap();
    let dispatched = rows.iter().position(|row| row.kind == "tool.dispatched"
        && row.content["call_id"] == "asked-list").unwrap();
    assert_eq!(rows[approved].content["outcome"], "approved");
    assert!(started < approved && approved < dispatched);
    let result = ended(&rows, "asked-list");
    assert_eq!(result["outcome"], "completed");
    assert_eq!(result["message"]["content"], default_result["message"]["content"]);
    let operations = fixture.relay.take();
    assert_eq!(observed(&operations).iter().filter(|op| **op == "file.list").count(), 1);
    assert_eq!(agent_snapshot(&fixture.engine, &session, "explicit-ask").await["permission"], explicit_permission);
    fixture.stop().await;
}

fn configure_workspace_tool_attempts(config: &mut Value, model: &Model, root: &Path) -> std::path::PathBuf {
    let nested = root.join("nested");
    let other = root.join("other");
    fs::create_dir(&nested).unwrap();
    fs::create_dir(&other).unwrap();
    fs::write(root.join("marker.txt"), "original workspace").unwrap();
    fs::write(nested.join("marker.txt"), "different directory").unwrap();
    fs::write(other.join("marker.txt"), "other workspace").unwrap();
    config["models"] = json!([{"id":"fixture","provider":"openai-responses","name":"fixture",
        "base_url":model.origin,"timeout_s":30,"max_retries":0}]);
    config["agent"] = json!({"name":"m","model_policy":{"model_id":"fixture"},
        "tools":["Read","ChangeDirectory","SwitchWorkspace"]});
    config["workspaces"]["list"].as_array_mut().unwrap()
        .push(json!({"id":"other","device":DEVICE_REF,"path":other,"name":"Other"}));
    config["permission"]["rules"] = json!([
        {"tools":"ChangeDirectory","agents":"*","match":{},"decision":"ask","reason":"Review directory changes"},
        {"tools":"SwitchWorkspace","agents":"*","match":{},"decision":"ask","reason":"Review workspace changes"},
    ]);
    other
}

fn assert_workspace_inventory(turn: &ModelTurn) {
    let tools = turn.request["tools"].as_array().unwrap();
    assert!(tools.iter().any(|tool| tool["name"] == "Read"));
    assert!(tools.iter().all(|tool| tool["name"] != "ChangeDirectory" && tool["name"] != "SwitchWorkspace"));
}

async fn reject_workspace_tool_attempts(
    model: &mut Model,
    turn: ModelTurn,
    engine: &Engine,
    session: &str,
    agent: &str,
) -> ModelTurn {
    assert_workspace_inventory(&turn);
    Model::answer_workspace_calls(turn, &[
        ("change-directory", "ChangeDirectory", json!({"path":"nested"})),
        ("switch-workspace", "SwitchWorkspace", json!({"workspace_id":"other"})),
    ]);
    let next = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
    assert_workspace_inventory(&next);
    let rows = engine.agent_journal(session, agent);
    for call in ["change-directory", "switch-workspace"] {
        let result = ended(&rows, call);
        assert_eq!(result["outcome"], "denied", "{call}");
        assert_eq!(result["deny_basis"]["source"], "tool_registry", "{call}");
        assert!(result.get("workspaces").is_none(), "{call}");
        assert!(!rows.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == call), "{call}");
    }
    assert!(!rows.iter().any(|row| row.kind == "approval.started"));
    next
}

// @scenario experimental-workspace-tools-unavailable@129ec1a6835a49e0
#[tokio::test]
async fn experimental_workspace_tools_are_hidden_and_only_configuration_selects_a_workspace() {
    let (fixture, mut config) = WorkspaceFixture::start().await;
    let mut model = Model::start_for("Read").await;
    let other = configure_workspace_tool_attempts(&mut config, &model, &fixture.root);
    let engine = &fixture.engine;
    let session = engine.new_run("workspace-tools-unavailable", &config).await;
    let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
    let original = agent_snapshot(engine, &session, "first").await["workspace"].clone();
    assert_eq!(original["id"], "fixture");
    assert_eq!(original["cwd"], json!(fixture.root));

    let next = reject_workspace_tool_attempts(&mut model, turn, engine, &session, "m").await;
    assert_eq!(agent_snapshot(engine, &session, "first").await["workspace"], original);
    assert!(fixture.relay.take().is_empty(), "hidden calls reached the device");
    Model::answer_workspace_calls(next, &[("read-original", "Read", json!({"path":"marker.txt"}))]);
    model.finish().await;
    let rows = wait_for_tool_run(engine, &session, "read-original").await;
    assert_eq!(ended(&rows, "read-original")["message"]["content"], "original workspace");

    config["workspaces"]["active"] = json!("other");
    send_config(engine, &session, "select-other", &config).await;
    let next = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
    assert_workspace_inventory(&next);
    Model::answer_workspace_calls(next, &[("read-other", "Read", json!({"path":"marker.txt"}))]);
    model.finish().await;
    let rows = wait_for_tool_run(engine, &session, "read-other").await;
    assert_eq!(ended(&rows, "read-other")["message"]["content"], "other workspace");
    let workspace = &agent_snapshot(engine, &session, "select-other").await["workspace"];
    assert_eq!(workspace["id"], "other");
    assert_eq!(workspace["cwd"], json!(other));
    assert_eq!(workspace["list"], original["list"]);
    fixture.stop().await;
}

#[tokio::test]
async fn subagent_cannot_use_hidden_workspace_tools_and_keeps_its_inherited_location() {
    let (fixture, mut config) = WorkspaceFixture::start().await;
    let mut parent = Model::start_for("DispatchSubagent").await;
    let mut child = Model::start_for("Read").await;
    let other = configure_workspace_tool_attempts(&mut config, &parent, &fixture.root);
    config["agent"]["tools"].as_array_mut().unwrap().push(json!("DispatchSubagent"));
    config["models"].as_array_mut().unwrap().push(json!({
        "id":"child","provider":"openai-responses","name":"child","base_url":child.origin,"timeout_s":30,"max_retries":0,
    }));
    config["subagents"] = json!([{
        "name":"explore","description":"Verify inherited workspace","model_policy":{"model_id":"child"},
        "tools":["Read","ChangeDirectory","SwitchWorkspace"],
    }]);

    let engine = &fixture.engine;
    let session = engine.new_run("child-workspace-tools-unavailable", &config).await;
    parent.workspace_calls(&[("delegate", "DispatchSubagent", json!({
        "template":"explore","task_title":"Inherited workspace","task":"Read the workspace marker.",
    }))]).await;
    parent.finish().await;
    let rows = wait_for_tool_run(engine, &session, "delegate").await;
    assert_eq!(ended(&rows, "delegate")["outcome"], "completed");
    let child_id: String = engine.database.query_row(
        "SELECT agent_id FROM view_agent WHERE session_id = ?1 AND parent_agent_id = 'm'",
        [&session], |row| row.get(0),
    ).unwrap();
    let child_snapshot = || async {
        let public = engine.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":child_id})).await;
        assert_eq!(public["snapshot"]["agent_id"], child_id);
        let agent = &public["snapshot"]["agents"][0];
        assert_eq!(agent["agent_id"], child_id);
        agent["workspace"].clone()
    };
    let turn = timeout(WAIT, child.turns.recv()).await.unwrap().unwrap();
    let original = agent_snapshot(engine, &session, "first").await["workspace"].clone();
    assert_eq!(child_snapshot().await, original);
    let next = reject_workspace_tool_attempts(&mut child, turn, engine, &session, &child_id).await;
    assert_eq!(child_snapshot().await, original);
    assert_eq!(agent_snapshot(engine, &session, "first").await["workspace"], original);
    assert!(fixture.relay.take().is_empty(), "hidden child calls reached the device");

    config["workspaces"]["active"] = json!("other");
    send_config(engine, &session, "select-other", &config).await;
    parent.workspace_calls(&[("parent-read", "Read", json!({"path":"marker.txt"}))]).await;
    parent.finish().await;
    let rows = wait_for_tool_run(engine, &session, "parent-read").await;
    assert_eq!(ended(&rows, "parent-read")["message"]["content"], "other workspace");
    let workspace = &agent_snapshot(engine, &session, "select-other").await["workspace"];
    assert_eq!(workspace["id"], "other");
    assert_eq!(workspace["cwd"], json!(other));
    assert_eq!(child_snapshot().await, original);

    Model::answer_workspace_calls(next, &[("child-read", "Read", json!({"path":"marker.txt"}))]);
    child.finish().await;
    let rows = engine.agent_journal(&session, &child_id);
    assert_eq!(ended(&rows, "child-read")["message"]["content"], "original workspace");
    parent.finish().await; // The child's completion wakes the parent.
    fixture.stop().await;
}

#[tokio::test]
async fn downloaded_skill_keeps_one_version_root_and_reuses_it() {
    let (fixture, mut config) = WorkspaceFixture::start().await;
    let mut model = Model::start_for("Skill").await;
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let body = "---\nname: review\n---\nPackaged skill\n";
    zip.start_file("repository-v2/SKILL.md", zip::write::SimpleFileOptions::default()).unwrap();
    zip.write_all(body.as_bytes()).unwrap();
    let payload = Bytes::from(zip.finish().unwrap().into_inner());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/review.zip", listener.local_addr().unwrap());
    let download = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        http1::Builder::new().keep_alive(false).serve_connection(
            TokioIo::new(stream),
            service_fn(move |req: Request<Incoming>| {
                assert_eq!(req.method(), "GET");
                assert_eq!(req.uri().path(), "/review.zip");
                let payload = payload.clone();
                async move { Ok::<_, Infallible>(Response::new(Full::new(payload))) }
            }),
        ).await.unwrap();
    });
    config["workspaces"]["list"][0] = json!({
        "id":"fixture", "root_uri":anywhere_engine_store::resource_locator::device_file_uri(DEVICE_REF, fixture.root.to_str().unwrap()).unwrap(),
    });
    let call = |id: &str| json!({"kind":"message", "text":id});
    config["agent"] = json!({
        "name":"m", "model_policy":{"model_id":"fixture"}, "tools":["Skill"],
        "skills":[{"name":"review","description":"Review the project","source_uri":url,"version":"v2"}],
    });
    config["models"] = json!([{
        "id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,
    }]);
    // Keep the asset namespace outside of the workspace.
    let root = fixture.root.parent().unwrap();
    config["devices"]["list"][0]["root"] = json!(root);
    let expected = root.join("assets/skills/review/v2");
    let session = fixture.engine.new_run("wrapped-zip-v2", &config).await;
    for id in ["wrapped-zip-v2", "reuse-zip-v2"] {
        if id == "reuse-zip-v2" {
            assert_eq!(fixture.engine.post("/sessions/inputs/submit", json!({
                "session_id":session,"request_id":id,"input":call(id),
            })).await, json!({"status":"accepted","request_id":id}));
        }
        model.skill(id, "review", DEVICE_REF).await;
        model.finish().await;
        let rows = wait_for_tool_run(&fixture.engine, &session, id).await;
        let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == id).unwrap();
        assert_eq!(ended.content["outcome"], "completed", "{}", ended.content);
        assert_skill_result(&ended.content, DEVICE_REF, &expected, body);
        assert_eq!(fs::read_to_string(expected.join("SKILL.md")).unwrap(), body);
        assert!(!expected.join("review").exists());
        assert!(!expected.join("repository-v2").exists());
    }
    timeout(WAIT, download).await.unwrap().unwrap();
    fixture.stop().await;
}
