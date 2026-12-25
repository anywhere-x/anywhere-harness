//! The built-in inventory is fixed by the explicit `tools` list and the agent role.
// @scenario device-tool-inventory-stability@06215070d111d03b
//!
//! Switching the active workspace, the Local/HTTP/WS transport, having no workspace
//! at all, or the Device being unreachable or lacking exec must not change the
//! model-facing inventory (order, names, schema, description). Those facts are
//! checked when a call is prepared, never when the list is built (DV-01, DV-02).

use super::*;

/// The file and Bash tools, in the order the model must see them.
const EXPLICIT_TOOLS: &[&str] = &[
    "Read",
    "List",
    "Glob",
    "Grep",
    "Write",
    "Edit",
    "CopyFile",
    "Bash",
];

#[test]
fn assembled_builtin_tools_have_registered_names_and_display_titles() {
    let config = EffectiveConfig {
        source_seq: NonZeroU64::new(1).unwrap(),
        value: Arc::new(Map::new()),
    };
    for is_main in [true, false] {
        let declarations = DeviceTools::builtin_declarations(&config, is_main);
        assert!(!declarations.is_empty());
        for tool in declarations {
            assert!(DeviceTools::is_registered_builtin_name(&tool.name), "{}", tool.name);
            let title = tool.title.as_deref().expect("built-in tool must declare its title");
            assert!(!title.trim().is_empty() && title.chars().count() <= 24, "{}", tool.name);
        }
    }
}

#[tokio::test]
async fn experimental_workspace_tools_are_neither_declared_nor_authorized() {
    use anywhere_engine_store::store::{
        ApprovedAction, ToolCatalogue, ToolSourceBatch, ToolSourceMode, ToolSourceResolution,
        ToolSourceStatus,
    };

    let fixture = Fixture::start(WriteReply::Known).await;
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let historical_source = ToolSourceResolution {
        name: "core".into(),
        kind: "builtin".into(),
        status: ToolSourceStatus::Ok,
        tools: Some(vec![json!({"name":"SwitchWorkspace"}), json!({"name":"ChangeDirectory"})]),
        reason: None,
        detail: None,
    };
    let mut restored = ToolCatalogue::default();
    restored.apply(&ToolSourceBatch {
        mode: ToolSourceMode::Initial,
        sources: vec![historical_source.clone()],
    }).unwrap();
    let restored = Arc::new(restored);
    let switch = {
        let mut switch = call("switch", "SwitchWorkspace", None);
        switch.arguments.insert("workspace_id".into(), Arg::String("selected".into()));
        switch
    };
    let change = call("change", "ChangeDirectory", Some("."));

    let experimental = json!(["SwitchWorkspace", "ChangeDirectory"]);
    for name in [&switch.name, &change.name] {
        assert!(!DeviceTools::is_registered_builtin_name(name));
        assert!(DeviceTools::accepts_builtin_tool_config_name(name));
    }
    for is_main in [true, false] {
        let bound = tools.bind_device_run("product", "session", "agent", &opener, &authority);
        bound.agent_role().set(is_main).unwrap();
        bound.install_sources(restored.clone());
        for (allowlist, expect_read) in [
            (None, true),
            (Some(Value::Null), true),
            // TL-37: an empty array loads no built-in tools.
            (Some(json!([])), false),
            (Some(json!(["Read", "SwitchWorkspace", "ChangeDirectory"])), true),
            (Some(experimental.clone()), false),
        ] {
            let mut config = fixture.config(&["Read"]);
            let value = Arc::make_mut(&mut config.value);
            match allowlist {
                Some(names) => { value.insert("tools".into(), names); }
                None => { value.remove("tools"); }
            }
            let public = DeviceTools::builtin_declarations(&config, is_main);
            let model = bound.declarations(&config).unwrap();
            assert_eq!(inventory(&public), inventory(&model));
            if expect_read {
                assert!(names(&model).contains(&"Read"));
            } else {
                assert!(model.is_empty(), "an explicit experimental-only list must stay empty");
            }
            for call in [&switch, &change] {
                assert!(!names(&model).contains(&call.name.as_str()), "{}", call.name);
                let (basis, _) = denial(&bound.prepare(&config, call).await.unwrap());
                assert_eq!(basis["source"], "tool_registry", "{}", call.name);

                let action = ApprovedAction {
                    name: call.name.clone(),
                    title: if call.name == "SwitchWorkspace" { "Switch Workspace" } else { "Change Directory" }.into(),
                    arguments: encode_fields(&call.arguments).unwrap(),
                    resolved_paths: None,
                    resolved_file: None,
                    bash_execution: None,
                    device_directories: None,
                    mcp_execution: None,
                };
                let approval = ApprovedTool {
                    block_id: "historical-approval",
                    started_seq: 12,
                    format_version: 3,
                    action: &action,
                    reason: &Map::new(),
                    provenance: &ConfigProvenance {
                        product_id: "product".into(),
                        product_auth_version: 7,
                        product_key_version: 3,
                    },
                };
                let ApprovedToolAuthorization::Deny { basis, .. } =
                    bound.revalidate_approved(&config, call, &approval).await.unwrap()
                else {
                    panic!("approved {} must remain unavailable", call.name);
                };
                assert_eq!(basis["source"], "tool_registry", "{}", call.name);
            }
        }
    }
    assert_eq!(restored.as_sources().unwrap().get("core"), Some(&historical_source));
    assert!(fixture.operations().is_empty());
    assert_eq!(authority.1.load(Ordering::Relaxed), 0);
}

/// The stable wire shape of one declaration: every field the model receives.
/// Property order inside `parameters` is part of the contract (TL-15), so the
/// schema is carried as the ordered `Value` rather than re-sorted.
fn inventory(tools: &[ResponsesTool]) -> Vec<String> {
    tools
        .iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters,
                "side_effect": tool.side_effect,
            }).to_string()
        })
        .collect()
}

// @scenario bash-frozen-execution@726b79dbdc86ec0e
#[tokio::test]
async fn model_http_inventory_and_remote_bash_dispatch() {
    model_http_remote_bash_dispatch("seatbelt", "workspace_default", None, None).await;
}

// @scenario sandbox-capability-none@3bce0e094176ddb4
// @scenario bash-frozen-execution@726b79dbdc86ec0e
#[tokio::test]
async fn model_http_full_access_runs_remote_bash_without_a_sandbox() {
    // sandbox-capability-none 经过 3：完全访问且没写拒绝名单、设备没有沙箱 → 判定可信，不带沙箱策略，
    // 命令照常执行。
    model_http_remote_bash_dispatch("none", "full_access", None, None).await;
}

// @scenario agent-credential-directory-reads@f8878c7ad5751229
#[tokio::test]
async fn model_http_remote_bash_projects_explicit_deny_paths() {
    model_http_remote_bash_dispatch(
        "seatbelt",
        "workspace_default",
        Some(("/workspace/read-deny", "/workspace/write-deny")),
        None,
    ).await;
}

#[tokio::test]
async fn model_http_remote_bash_relays_bounded_policy_refusal() {
    model_http_remote_bash_dispatch("seatbelt", "workspace_default", None, Some("PERMISSION_DENIED")).await;
}

// @scenario sandbox-capability-none@3bce0e094176ddb4
// @scenario bash-sandbox-diagnostics@77bb9a0a2141feea
#[tokio::test]
async fn model_http_remote_bash_device_refuses_bounded_policy_without_sandbox() {
    // permissions.py:427–428 called this no_sandbox. The Device now refuses it
    // after dispatch and the model receives the Device's wire code and reason.
    // sandbox-capability-none 经过 1：有边界、设备没有沙箱 → 引擎下发受限策略，设备明确拒绝并返回原因，
    // 不转为审批，引擎原样转述，不重新派发。
    model_http_remote_bash_dispatch("none", "workspace_default", None, Some("DEVICE_UNSUPPORTED")).await;
}

async fn model_http_remote_bash_dispatch(
    sandbox: &'static str,
    preset: &str,
    deny_paths: Option<(&str, &str)>,
    refusal: Option<&str>,
) {
    use anywhere_engine_runtime::{
        execution::{AdvanceOutcome, AdvanceTarget, ResponsesRunModel, Terminal, advance},
        model_http::ResponsesClient,
        model_port::ModelPolicy,
    };
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, ScheduledAdmissionStore, NewSession,
            PreparedUserMessage, ProductSource, SessionAdmission,
            observe::ObserveStore,
        },
    };

    struct DispatchAuthority;
    impl DeviceAuthority for DispatchAuthority {
        fn authorize<'a>(&'a self, _: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
            Box::pin(std::future::ready(Some(DevicePrincipal {
                product_id: "product".into(),
                product_auth_version: 7,
                product_key_version: 3,
            })))
        }
        fn authorize_dispatch<'a>(
            &'a self,
            config: &'a EffectiveConfig,
            _: &'a anywhere_engine_store::store::LeaseToken,
        ) -> PortFuture<'a, Option<DevicePrincipal>> {
            self.authorize(config)
        }
    }

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "product",
        product_auth_version: 7,
        product_key_version: 3,
        expires_at: f64::MAX,
    };
    let data = tempfile::tempdir().unwrap();
    let db_path = data.path().join("fixture.db");
    let store = SqliteProvider::open(&db_path, NonZeroU16::MIN).await.unwrap();
    rusqlite::Connection::open(&db_path).unwrap().execute(
        "INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
         VALUES ('product', 'fixture', 'fixture-public-key', '2030-01-01T00:00:00Z', 7, 3)", [],
    ).unwrap();
    let SessionAdmission::Created(session) = store.create_session_current(
        NewSession {
            product: PRODUCT, request_id: "fixture-session", main_agent_id: "agent", metadata: None,
        },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("new session required") };

    let reply = if refusal.is_some() { WriteReply::KnownFailure } else { WriteReply::Known };
    let device = Fixture::start_for_session(reply, &session, "/bin/sh", sandbox).await;
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let seen = requests.clone();
    let serving = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let seen = seen.clone();
            let _ = http1::Builder::new().keep_alive(false).serve_connection(
                TokioIo::new(socket), service_fn(move |request: Request<Incoming>| {
                    let seen = seen.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let bytes = request.into_body().collect().await?.to_bytes();
                        let mut requests = seen.lock().unwrap();
                        requests.push(serde_json::from_slice(&bytes).unwrap());
                        let event = if requests.len() == 1 {
                            json!({"type":"response.output_item.done","output_index":0,"item":{
                                "type":"function_call","call_id":"remote-marker","name":"Bash",
                                "arguments":json!({"command":"printf remote-marker > dispatched.txt"}).to_string()
                            }})
                        } else {
                            json!({"type":"response.output_text.delta","delta":"done"})
                        };
                        let stream = format!("event: {}\ndata: {event}\n\nevent: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\"}}}}\n\n", event["type"].as_str().unwrap());
                        Ok::<_, hyper::Error>(Response::builder().header("content-type", "text/event-stream")
                            .body(Full::new(Bytes::from(stream))).unwrap())
                    }
                }),
            ).await;
        }
    });
    let mut config = shell_preset(&device, EXPLICIT_TOOLS, preset, deny_paths);
    Arc::make_mut(&mut config.value).insert("model".into(), json!({
        "name":"fixture-model", "provider":"openai-responses", "base_url":model_url, "max_retries":0,
    }));
    store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "agent", request_id: "fixture-message",
        body: "Run the fixture command", title: None, config: &pending_config(&config.value), metadata: None,
    }).await.unwrap();
    let tools = DeviceTools::new().unwrap();
    let opener = Opener::default();
    let bound = tools.bind_opener("product", &session, "agent", &opener, &DispatchAuthority);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let model = ResponsesRunModel::new(&policy, "product", None, |config: &EffectiveConfig| {
        bound.declarations(config)
    }).with_agent_role(bound.agent_role());
    let result = tokio::time::timeout(std::time::Duration::from_secs(15), advance(
        &store,
        AdvanceTarget { product_id: PRODUCT.product_id, session_id: &session, agent_id: "agent", proposed_run_id: "fixture-run", holder: "fixture-node" },
        &model, &bound, std::future::pending(),
    )).await;
    serving.abort();
    assert!(matches!(result.unwrap().unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let definitions = requests[0]["tools"].as_array().unwrap();
    assert_eq!(definitions.iter().map(|tool| tool["name"].as_str().unwrap()).collect::<Vec<_>>(), ["Read", "List", "Glob", "Grep", "apply_patch", "CopyFile", "Bash"]);
    assert_eq!(requests[0]["tools"].to_string(), requests[1]["tools"].to_string());
    let output = requests[1]["input"].as_array().unwrap().iter()
        .find(|item| item["type"] == "function_call_output" && item["call_id"] == "remote-marker")
        .unwrap();
    // DV-09: a bounded command asks the Device to verify its sandbox once, between the working
    // directory and the exec; an unbounded one (`full_access`) never asks, so its list is unchanged.
    let initial_context = requests[0]["input"].as_array().unwrap().iter()
        .filter_map(|item| item["content"].as_str())
        .find(|content| content.contains("## Current Workspace"))
        .expect("the HTTP workspace reminder reaches the model");
    assert!(initial_context.contains("OS: `Unspecified`"), "{initial_context}");
    assert!(initial_context.contains("Shell: `Unspecified`"), "{initial_context}");
    let resolved_context = requests[1]["input"].as_array().unwrap().iter()
        .filter_map(|item| item["content"].as_str())
        .find(|content| content.contains("## Available Workspaces Changed"))
        .expect("the Bash binding refreshes the HTTP workspace reminder");
    assert!(resolved_context.contains("OS: `posix`"), "{resolved_context}");
    assert!(resolved_context.contains("Shell: `/bin/sh`"), "{resolved_context}");
    assert!(resolved_context.contains("Shell syntax: `posix`"), "{resolved_context}");
    let expected_operations: Vec<&str> = if preset == "full_access" {
        vec!["identity", "capabilities", "file.stat", "exec"]
    } else {
        vec!["identity", "capabilities", "file.stat", "capabilities!probe", "exec"]
    };
    assert_eq!(device.operations(), expected_operations, "Bash output: {output}");
    let marker = device.disk.path().join("dispatched.txt");
    if let Some(code) = refusal {
        assert!(!marker.exists());
        let text = output["output"].as_str().unwrap();
        assert!(text.contains(code), "{output}");
        let reason = if sandbox == "none" {
            "Bubblewrap is not installed on this Device"
        } else {
            "The Device denied access to the command working directory"
        };
        assert!(text.contains(reason), "{output}");
        if sandbox == "none" {
            let system = requests[0]["input"].as_array().unwrap().iter()
                .find(|item| item["role"] == "system").unwrap()["content"].as_str().unwrap();
            for instruction in ["when path permissions limit the command", "unrestricted access",
                "approved outside-sandbox runs", "refuses with its reason"] {
                assert!(system.contains(instruction), "missing {instruction:?} in {system}");
            }
        }
    } else {
        assert_eq!(fs::read_to_string(marker).unwrap(), "remote-marker");
    }
    let policy = device.exec_policy.lock().unwrap();
    let expected = if preset == "full_access" {
        json!({"apply_sandbox":false,"outside_sandbox":false})
    } else {
        let read_denied: Vec<_> = deny_paths.map(|(read, _)| read).into_iter().collect();
        let write_denied: Vec<_> = deny_paths.map(|(_, write)| write).into_iter().collect();
        json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{
            "writable":["/workspace"],"read_denied":read_denied,"write_denied":write_denied
        }})
    };
    assert_eq!(policy.as_ref(), Some(&expected));
    let db = rusqlite::Connection::open_with_flags(&db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let content: String = db.query_row(
        "SELECT content FROM journal WHERE product_id = ?1 AND session_id = ?2 AND type = 'tool.dispatched'",
        rusqlite::params![PRODUCT.product_id, &session], |row| row.get(0),
    ).unwrap();
    let dispatch: Value = serde_json::from_str(&content).unwrap();
    assert_eq!(dispatch["bash_execution"], json!({
        "device_id": "ref", "stable_device_id": DEVICE, "cwd": "/workspace",
        "sandbox_paths": expected["sandbox_paths"],
    }));
    assert!(dispatch.get("resolved_paths").is_none());
    let timeline = store.session_timeline(PRODUCT, &session, 50, None).await.unwrap();
    let tool = timeline.items.into_iter().map(|entry| entry.into_session_item())
        .find(|item| item["item_id"] == "tool:remote-marker").unwrap();
    assert!(tool.get("bash_execution").is_none());
    if preset == "full_access" {
        // 无沙箱策略：不带任何沙箱路径（sandbox-capability-none 经过 3）。设备有没有沙箱不参与。
        assert!(policy.as_ref().unwrap().get("sandbox_paths").is_none(),
            "a no-policy request carries no sandbox paths: {policy:?}");
    }
    if refusal.is_some() {
        // 带沙箱策略而设备没有沙箱：是一次可信的设备结果，引擎原样转述，不回退重派
        // （sandbox-capability-none 经过 1）。设备只收到一次 exec。
        let execs = device.operations().iter().filter(|op| *op == "exec").count();
        assert_eq!(execs, 1, "a Device refusal is relayed, never retried with another policy");
    }
}

fn shell_preset(
    fixture: &Fixture,
    tools: &[&str],
    preset: &str,
    deny_paths: Option<(&str, &str)>,
) -> EffectiveConfig {
    let mut config = fixture.config(tools);
    let mut raw = json!({"permission":{"preset":preset}});
    if let Some((read, write)) = deny_paths {
        raw["permission"]["description"] = json!("Fixture with explicit denies");
        raw["permission"]["paths"] = json!({"read":{"deny":[read]},"write":{"deny":[write]}});
    }
    super::super::normalize::normalize_main_permission(&mut raw).unwrap();
    Arc::make_mut(&mut config.value).insert("permission".into(), raw["permission"].clone());
    config
}

fn names(tools: &[ResponsesTool]) -> Vec<&str> {
    tools.iter().map(|tool| tool.name.as_str()).collect()
}

fn bash_call(id: &str, command: &str) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "Bash".into(),
        side_effect: true,
        inbox_wait_only: false,
        ..ToolCall::default()
    };
    call.arguments
        .insert("command".into(), Arg::String(command.into()));
    call
}

fn read_call(id: &str) -> ToolCall {
    let mut read = call(id, "Read", Some("hello.txt"));
    read.arguments.insert("range".into(), Arg::String("bytes=0-0".into()));
    read
}

// @scenario agent-credential-directory-reads@f8878c7ad5751229
#[tokio::test]
async fn file_read_honors_an_explicit_deny_under_full_access() {
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "none").await;
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let unrestricted = shell_preset(&fixture, &["Read"], "full_access", None);
    let read = call("read-allowed", "Read", Some("hello.txt"));
    assert!(matches!(bound.prepare(&unrestricted, &read).await.unwrap(), ToolAuthorization::Allow { .. }));
    assert_eq!(
        message(bound.execute(&unrestricted, &read).await, ToolStatus::Completed).content,
        "é中\n"
    );

    let restricted = shell_preset(
        &fixture,
        &["Read"],
        "full_access",
        Some(("/workspace/hello.txt", "/workspace/other.txt")),
    );
    assert_path_denial(
        &fixture,
        &bound,
        &restricted,
        &call("read-explicit-deny", "Read", Some("hello.txt")),
        RESOLVED_DENIAL,
    ).await;
}

fn denial(authorization: &ToolAuthorization) -> (Map<String, Value>, String) {
    let ToolAuthorization::Deny { basis, reason } = authorization else {
        panic!("expected a denial")
    };
    (basis.clone(), reason.clone())
}

fn device_only(tools: &[ResponsesTool]) -> Vec<&str> {
    tools
        .iter()
        .map(|tool| tool.name.as_str())
        .filter(|name| EXPLICIT_TOOLS.contains(name))
        .collect()
}

// @scenario initial-tool-allowlist@37a12cd22025a0fc
#[tokio::test]
async fn builtin_inventory_is_identical_across_workspace_transport_and_device_facts() {
    // A run-capable remote Device that is never contacted while listing.
    let fixture = Fixture::start_shell(WriteReply::Known, "/bin/sh").await;
    let reference = fixture.config(EXPLICIT_TOOLS);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let main = tools.bind_opener("product", "session", "agent", &opener, &authority);

    // 1. The public path (DeviceTools) and the model path (BoundDeviceTools)
    //    agree, and neither performs Device I/O.
    let public = tools.declarations(&reference, true);
    let model = main.declarations(&reference).unwrap();
    assert_eq!(inventory(&public), inventory(&model));
    assert_eq!(names(&model), EXPLICIT_TOOLS);
    assert!(
        fixture.operations().is_empty(),
        "listing must not contact the Device"
    );
    assert_eq!(
        authority.1.load(Ordering::Relaxed),
        0,
        "listing must not consult authority"
    );

    // 2. Every device fact that could prune the list leaves it byte-identical.
    // `config.value` is the committed request config (`Arc<Map<String, Value>>`).
    let variant = |edit: &dyn Fn(&mut Map<String, Value>)| -> EffectiveConfig {
        let mut config = reference.clone();
        edit(Arc::make_mut(&mut config.value));
        config
    };
    let second_endpoint = reference.value["devices"]["list"][0]["base_url"].clone();
    let edits: Vec<(&str, Box<dyn Fn(&mut Map<String, Value>)>)> = vec![
        (
            "no workspace",
            Box::new(|value| {
                value.remove("workspaces");
            }),
        ),
        (
            "no active workspace",
            Box::new(|value| {
                value.get_mut("workspaces").unwrap()["active"] = Value::Null;
            }),
        ),
        (
            "no devices at all",
            Box::new(|value| {
                value.insert("devices".into(), json!({"list":[]}));
            }),
        ),
        (
            "active device missing from list",
            Box::new(|value| {
                value.get_mut("workspaces").unwrap()["list"][0]["device"] = json!("gone");
            }),
        ),
        (
            "ws transport (no reverse route)",
            Box::new(|value| {
                let device = &mut value.get_mut("devices").unwrap()["list"][0];
                device["type"] = json!("ws");
                device["endpoint"] = json!("fixture-endpoint");
                device.as_object_mut().unwrap().remove("base_url");
            }),
        ),
        (
            "local transport (no Local runtime)",
            Box::new(|value| {
                let device = &mut value.get_mut("devices").unwrap()["list"][0];
                device["type"] = json!("local");
                device.as_object_mut().unwrap().remove("base_url");
                device.as_object_mut().unwrap().remove("device_id");
            }),
        ),
        (
            "second workspace on another device",
            Box::new(move |value| {
                value.get_mut("devices").unwrap()["list"].as_array_mut().unwrap().push(json!({
                    "id":"ref-2","type":"http","root":"/device-root","base_url":second_endpoint,
                    "token":{"$secret":{"kid":"test","nonce":"test","ct":"test"}}}));
                value.get_mut("workspaces").unwrap()["list"].as_array_mut().unwrap().push(
                    json!({"id":"other","device":"ref-2","path":"/elsewhere"}));
                value.get_mut("workspaces").unwrap()["active"] = json!("other");
            }),
        ),
    ];
    let variants: Vec<(&str, EffectiveConfig)> =
        edits.iter().map(|(label, edit)| (*label, variant(edit.as_ref()))).collect();
    for (label, config) in &variants {
        assert_eq!(
            inventory(&tools.declarations(config, true)),
            inventory(&public),
            "public: {label}"
        );
        assert_eq!(
            inventory(&main.declarations(config).unwrap()),
            inventory(&model),
            "model: {label}"
        );
    }
    assert!(
        fixture.operations().is_empty(),
        "listing must not contact the Device"
    );
    assert_eq!(
        authority.1.load(Ordering::Relaxed),
        0,
        "listing must not consult authority"
    );

    // 3. The agent role still trims the orchestration tools (TL-03) and nothing else.
    let child = tools.bind_device_run("product", "session", "child", &opener, &authority);
    child.agent_role().set(false).unwrap();
    let child_model = child.declarations(&reference).unwrap();
    for name in [
        "DispatchSubagent",
        "SendSubagentMessage",
        "StopSubagent",
        "ListSubagents",
        "SubagentStatus",
    ] {
        assert!(
            !child_model.iter().any(|tool| tool.name == name),
            "subagent must not see {name}"
        );
    }
    assert_eq!(device_only(&child_model), EXPLICIT_TOOLS);
    for (label, config) in &variants {
        assert_eq!(inventory(&child.declarations(config).unwrap()), inventory(&child_model), "child: {label}");
    }
    let child_public = tools.declarations(&reference, false);
    assert_eq!(
        inventory(&child_public),
        inventory(&child_model),
        "public path agrees for the subagent"
    );
    assert!(fixture.operations().is_empty());
}

// @scenario device-execution@e603d3fdeab05c8a
#[tokio::test]
async fn a_capable_authorized_remote_device_authorizes_bash_through_the_declared_tool() {
    let fixture = Fixture::start_shell(WriteReply::Known, "/bin/sh").await;
    let config = fixture.config(&["Bash"]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    // Visible without a discovery step and before any Device contact.
    assert_eq!(names(&bound.declarations(&config).unwrap()), ["Bash"]);
    assert!(fixture.operations().is_empty());

    let ToolAuthorization::Allow { basis, .. } = bound
        .prepare(&config, &bash_call("remote-marker", "printf harmless-marker"))
        .await
        .unwrap()
    else {
        panic!("a run-capable Device with a verified sandbox must authorize Bash")
    };
    assert_eq!(basis["device_id"], "ref");
    assert_eq!(basis["sandbox"], if cfg!(target_os = "macos") { "seatbelt" } else { "bubblewrap" });
    assert_eq!(
        fixture.operations(),
        // DV-09: the bounded plan asked the Device to verify its sandbox once, after the cwd.
        ["identity", "capabilities", "file.stat", "capabilities!probe"],
        "authorization binds the Device and verifies the working directory"
    );
}

// @scenario device-execution@e603d3fdeab05c8a
#[tokio::test]
async fn device_tools_without_a_workspace_are_refused_before_dispatch_and_never_touch_a_device() {
    let fixture = Fixture::start_shell(WriteReply::Known, "/bin/sh").await;
    let selected = fixture.config(EXPLICIT_TOOLS);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let expected = inventory(&bound.declarations(&selected).unwrap());

    for omit_inventory in [false, true] {
        let mut config = selected.clone();
        let settings = Arc::make_mut(&mut config.value);
        if omit_inventory {
            settings.remove("workspaces");
        } else {
            settings["workspaces"].as_object_mut().unwrap().remove("active");
        }
        assert_eq!(inventory(&bound.declarations(&config).unwrap()), expected);
        for call in [bash_call("no-space-bash", "printf x"), read_call("no-space-read")] {
            let (basis, reason) = denial(&bound.prepare(&config, &call).await.unwrap());
            assert_eq!(basis["source"], "device_binding");
            assert_eq!(basis["code"], "NO_ACTIVE_WORKSPACE");
            assert!(reason.contains("Select a workspace first"), "{reason}");
        }
    }
    assert!(
        fixture.operations().is_empty(),
        "no Device I/O without a workspace"
    );
    assert_eq!(
        authority.1.load(Ordering::Relaxed),
        0,
        "no Device principal without a workspace"
    );
    assert!(!fixture.disk.path().join("x").exists());
}

#[tokio::test]
async fn unavailable_ws_reports_a_device_error_without_changing_the_inventory() {
    let fixture = Fixture::start_shell(WriteReply::Known, "/bin/sh").await;
    let http = fixture.config(EXPLICIT_TOOLS);
    let mut ws = http.clone();
    let settings = Arc::make_mut(&mut ws.value);
    settings["devices"]["list"].as_array_mut().unwrap().push(json!({
        "id":"reverse", "type":"ws", "root":"/device-root", "endpoint":"fixture-endpoint",
        "token":{"$secret":{"kid":"test","nonce":"test","ct":"test"}}
    }));
    settings["workspaces"]["list"].as_array_mut().unwrap().push(json!({
        "id":"ws-space", "device":"reverse", "path":"/workspace"
    }));
    settings["workspaces"]["active"] = json!("ws-space");
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let expected = inventory(&bound.declarations(&http).unwrap());
    assert_eq!(inventory(&bound.declarations(&ws).unwrap()), expected);
    assert_eq!(inventory(&tools.declarations(&ws, true)), expected);

    let mut copy = call("ws-copy", "CopyFile", None);
    for (name, value) in [
        ("source_path", "hello.txt"),
        ("target_path", "file://ref/workspace/copied.txt"),
    ] {
        copy.arguments.insert(name.into(), Arg::String(value.into()));
    }
    let calls = [
        read_call("ws-read"),
        call("ws-write", "Write", Some("written.txt")),
        copy,
        bash_call("ws-bash", "printf x > dispatched.txt"),
    ];
    for call in &calls {
        let (basis, reason) = denial(&bound.prepare(&ws, call).await.unwrap());
        assert_eq!(basis["source"], "device_binding", "{}", call.name);
        assert_eq!(basis["code"], "DEVICE_UNREACHABLE", "{}", call.name);
        assert!(reason.contains("unreachable") && reason.contains("Check its connection"), "{reason}");
        assert!(!reason.contains("transport"), "{reason}");
    }
    assert_eq!(inventory(&bound.declarations(&ws).unwrap()), expected);
    assert!(fixture.operations().is_empty(), "the HTTP workspace was never used as a fallback");
    for marker in ["written.txt", "copied.txt", "dispatched.txt"] {
        assert!(!fixture.disk.path().join(marker).exists());
    }
    assert!(bound.prepared.lock().unwrap().is_empty());
    assert!(bound.bash_prepared.lock().unwrap().is_empty());

    let mut excluded = ws;
    let settings = Arc::make_mut(&mut excluded.value);
    settings.insert("tools".into(), json!(["List"]));
    settings.remove("workspaces");
    let lookups = authority.1.load(Ordering::Relaxed);
    for call in &calls {
        let (basis, _) = denial(&bound.prepare(&excluded, call).await.unwrap());
        assert_eq!(basis["source"], "tool_registry", "{}", call.name);
    }
    assert_eq!(authority.1.load(Ordering::Relaxed), lookups);
}

// @scenario device-execution@e603d3fdeab05c8a
#[tokio::test]
async fn bash_on_a_device_without_exec_is_refused_before_dispatch() {
    // The Device reports no usable Shell, independently of its identity.
    let fixture = Fixture::start(WriteReply::Known).await;
    let config = fixture.config(&["Bash", "Read"]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    assert_eq!(names(&bound.declarations(&config).unwrap()), ["Read", "Bash"]);
    assert!(fixture.operations().is_empty());

    let (basis, _) = denial(
        &bound
            .prepare(&config, &bash_call("no-exec", "printf x"))
            .await
            .unwrap(),
    );
    assert_eq!(basis["code"], "DEVICE_UNSUPPORTED");
    assert!(
        !fixture.operations().iter().any(|operation| operation == "exec"),
        "a Device without exec never receives an exec request: {:?}",
        fixture.operations()
    );
    // The file tool on the same Device still works: the refusal is per tool, not per Device.
    assert!(matches!(
        bound.prepare(&config, &read_call("read-ok")).await.unwrap(),
        ToolAuthorization::Allow { .. }
    ));
    assert!(!fixture.operations().iter().any(|operation| operation == "exec"));
}

// @scenario sandbox-capability-none@3bce0e094176ddb4
// @scenario sandbox-bare-and-workspace@5a4bc0abf5ee6296
#[tokio::test]
async fn bash_with_exec_but_no_confined_sandbox_stays_visible_and_gets_a_bounded_plan() {
    let fixture = Fixture::start_device(WriteReply::Known, "/bin/sh", "none").await;
    let config = shell_preset(&fixture, &["Bash"], "workspace_default", None);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    assert_eq!(names(&bound.declarations(&config).unwrap()), ["Bash"]);
    assert!(fixture.operations().is_empty());

    // PM-23 leaves enforcement to the Device, with no approval for ordinary
    // commands. The bounded plan must never turn into a bare request.
    let ToolAuthorization::Allow { basis, .. } = bound
        .prepare(&config, &bash_call("no-sandbox", "printf x"))
        .await
        .unwrap()
    else {
        panic!("the Engine must prepare the bounded policy for the Device");
    };
    assert_eq!(basis["code"], "sandbox_inside");
    // sandbox-capability-none 经过 1：有边界、设备没有沙箱 → 引擎下发受限策略，这次调用不转为审批，
    // 也不由引擎按设备的 `sandbox` 声明预先拒绝。`Allow` 而非 `Ask`/`Deny` 就是「不转审批、不预判」。
    assert_eq!(basis["sandbox"], "none", "the Device's claim is reported, not acted on");
    assert!(basis.get("escalated").is_none(), "an ordinary command is not an escape");
    // DV-09: the bounded plan asked the Device to verify its sandbox once; the measured `none`
    // is reported as it is, and the Device — not the Engine — refuses the policy at dispatch.
    assert_eq!(fixture.operations(), ["identity", "capabilities", "file.stat", "capabilities!probe"]);
}

// @scenario device-execution@e603d3fdeab05c8a
#[tokio::test]
async fn an_unreachable_device_leaves_the_inventory_intact_and_fails_only_the_call() {
    let mut config = Fixture::start(WriteReply::Known).await.config(EXPLICIT_TOOLS);
    // Point at a port nobody listens on; the listing fixture is dropped.
    Arc::make_mut(&mut config.value)["devices"]["list"][0]["base_url"] =
        json!("http://127.0.0.1:9");
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    assert_eq!(names(&bound.declarations(&config).unwrap()), EXPLICIT_TOOLS);
    for call in [
        bash_call("unreachable", "printf x"),
        read_call("unreachable-read"),
    ] {
        let (basis, reason) = denial(&bound.prepare(&config, &call).await.unwrap());
        assert_eq!(basis["source"], "device_binding", "{}", call.name);
        assert_eq!(basis["code"], "DEVICE_UNREACHABLE", "{}", call.name);
        assert!(
            reason.contains("unreachable") && reason.contains("DEVICE_UNREACHABLE"),
            "{}: unexpected reason: {reason}",
            call.name
        );
        assert!(
            !reason.contains("127.0.0.1") && !reason.contains("http://"),
            "{}: must not leak endpoint URL: {reason}",
            call.name
        );
    }
    assert_eq!(
        names(&bound.declarations(&config).unwrap()),
        EXPLICIT_TOOLS,
        "a failed call does not prune the list"
    );
}

#[test]
fn discovery_failures_report_explicit_device_error_reasons() {
    use super::super::http::DeviceError;
    use super::super::operation::Failure;

    for (code, expected_fragment) in [
        ("DEVICE_UNREACHABLE", "unreachable"),
        ("DEVICE_UNAVAILABLE", "unavailable"),
        ("DEVICE_NOT_FOUND", "not found"),
        ("DEVICE_UNSUPPORTED", "does not support"),
        ("DEVICE_TLS_VERIFICATION_FAILED", "TLS"),
        ("DEVICE_PROTOCOL_TOO_OLD", "too old"),
        ("DEVICE_PROTOCOL_INCOMPATIBLE", "incompatible"),
        ("DEVICE_PROTOCOL_VIOLATION", "invalid protocol response"),
        ("CREDENTIAL_INVALID", "credential"),
        ("PERMISSION_DENIED", "denied access"),
        ("RUNTIME_INSTANCE_MISMATCH", "device session changed. Request approval again"),
        ("RESULT_UNKNOWN", "Check its result before retrying"),
        ("REQUEST_EXPIRED", "expired"),
    ] {
        let failure = Failure::discovery(DeviceError::before_send(code));
        assert_eq!(failure.code, Some(code));
        assert!(
            failure.reason.contains(code) && failure.reason.contains(expected_fragment),
            "{code}: {}",
            failure.reason
        );
    }
}

use pending_fixture_config::pending_config;

#[path = "../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;

// @scenario write-custom-patch@ef3452a72ad61852
#[test]
fn write_group_follows_current_protocol_for_both_roles() {
    for main in [false, true] {
        for provider in ["openai-responses", "openai-chat", "anthropic-messages"] {
            for (selection, capability) in [("Write", None), ("Write", Some(true)), ("Write", Some(false)), ("!Write", Some(false)), ("!Write", Some(true))] {
                let excluded = selection.starts_with('!');
                let mut value = json!({"model":{"provider":provider}, "tools":[selection]});
                if let Some(supported) = capability { value["model"]["supports_custom_tools"] = json!(supported); }
                let config = EffectiveConfig { source_seq: NonZeroU64::new(1).unwrap(),
                    value: Arc::new(value.as_object().unwrap().clone()) };
                let tools = DeviceTools::builtin_declarations(&config, main);
                let names: Vec<_> = tools.iter().map(|tool| tool.name.as_str()).collect();
                if excluded {
                    // TL-37: "!Write" removes the write group; every other built-in loads.
                    assert!(!names.contains(&"Write") && !names.contains(&"Edit") && !names.contains(&"apply_patch"),
                        "{provider} main={main}: {names:?}");
                    assert!(names.contains(&"Read") && names.contains(&"Bash"),
                        "{provider} main={main}: {names:?}");
                } else {
                    let expected: &[&str] = if provider == "openai-responses" && capability != Some(false) {
                        &["apply_patch"]
                    } else { &["Write", "Edit"] };
                    assert_eq!(names, expected, "{provider} main={main}");
                }
                if !excluded {
                    assert!(tools.iter().all(|tool| tool.side_effect));
                }
            }
        }
    }
}
