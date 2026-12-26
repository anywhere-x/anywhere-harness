use super::*;

#[tokio::test]
// @scenario rust-windows-sandbox-embedded@15ccb7fc0f599a50
// @scenario windows-sandbox-host-scope@a7bcdbcc1b1be065
// @scenario windows-sandbox-launch@209621cbf9727117
async fn embedded_windows_device_probes_and_enforces_the_sandbox() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let root = Path::new(root.to_str().unwrap().strip_prefix(r"\\?\").unwrap());
    let work = root.join("workspace");
    let a = work.join("a");
    let b = work.join("b");
    let inaccessible = work.join("denied");
    let neighbor = work.join("denied-neighbor");
    for path in [&a, &b, &inaccessible, &neighbor] { fs::create_dir_all(path).unwrap(); }
    let engine = Engine::start(root, true, Some(json!({"profile_dir":root.join("runtime-profile"),
        "device_executable":fixture_device_binary::device_binary(),"scope":{
        "operations":["capabilities","file.stat","exec"],
        "read_roots":[root],"write_roots":[root],"deny_roots":[inaccessible],"allow_unsandboxed":true,
    }}))).await;
    let auth = engine.register().await;
    assert_eq!(engine.identity(&auth).await, json!({"allowed":true,"runtime_bound":true,"available":true}));
    let workspace = json!({"id":"sandbox-workspace","path":work,
        "device":{"id":"local-sandbox-device","type":"local","root":work}});
    let probe = || engine.post("/v1/devices/probe", Some(&auth), json!({
        "authorization_context_id":"fixture-product-local-windows","workspace":workspace,"capabilities_only":true,
    }));
    let before = probe().await;
    assert!(before["capabilities"].get("kind").is_none());
    assert_eq!(before["capabilities"]["sandbox"], "none", "{before}");
    let tmp = before["capabilities"]["directories"]["tmp"].as_str().expect("the device produces its own temp");
    assert_ne!(tmp, root.to_str().unwrap());
    let exec = |id: &str, command: &str, paths: Value| {
        engine.http.post(format!("{}/v1/devices/exec", engine.base_url))
            .bearer_auth(&auth).json(&json!({
                "authorization_context_id":"fixture-product-local-windows","workspace":workspace,
                "command":command,"cwd":work,"request_id":id,
                "apply_sandbox":true,"sandbox_paths":paths,
            })).send()
    };
    let anonymous = engine.http.post(format!("{}/v1/devices/exec", engine.base_url))
        .json(&json!({
            "authorization_context_id":"fixture-product-local-windows","workspace":workspace,
            "command":"Set-Content a/anonymous.txt denied -ErrorAction Stop","cwd":work,
            "request_id":"anonymous-launch","apply_sandbox":true,"sandbox_paths":{"writable":[a,tmp]},
        })).send().await.unwrap();
    assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
    assert!(!a.join("anonymous.txt").exists());
    let refused = exec("deny-root", "Set-Content a/oops.txt no", json!({"writable":[work, tmp]})).await.unwrap();
    let detail: Value = refused.json().await.unwrap();
    assert_eq!(detail["error"], "PERMISSION_DENIED", "{detail}");
    assert!(!a.join("oops.txt").exists());
    let allowed = exec("allow-prefix-neighbor", "Set-Content denied-neighbor/ok.txt yes -ErrorAction Stop",
        json!({"writable":[neighbor, tmp]})).await.unwrap();
    assert!(allowed.status().is_success(), "neighbor status {}", allowed.status());
    let result: Value = allowed.json().await.unwrap();
    assert_eq!(result["exit_code"], 0, "{result}");
    assert!(neighbor.join("ok.txt").is_file());

    // DV-12: the operator opted into bare launches. Its protected subtree
    // declaration is for sandbox plans. Ordinary writes still have OS authority.
    let bare = engine.http.post(format!("{}/v1/devices/exec", engine.base_url))
        .bearer_auth(&auth).json(&json!({
            "authorization_context_id":"fixture-product-local-windows","workspace":workspace,
            "command":"Set-Content denied/bare-test.txt yes -ErrorAction Stop","cwd":work,
            "request_id":"allow-independent-bare-call","apply_sandbox":false,
        })).send().await.unwrap();
    assert!(bare.status().is_success(), "bare launch status {}", bare.status());
    let result: Value = bare.json().await.unwrap();
    assert_eq!(result["exit_code"], 0, "{result}");
    assert!(inaccessible.join("bare-test.txt").is_file());
    let first = exec("first-write", "Set-Content a/first.txt first -ErrorAction Stop; Set-Content b/first.txt first -ErrorAction Stop", json!({"writable":[a,b,tmp]})).await.unwrap();
    let body: Value = first.json().await.unwrap();
    assert_eq!(body["exit_code"], 0, "{body}");
    assert!(a.join("first.txt").is_file() && b.join("first.txt").is_file());
    let after = probe().await;
    assert_eq!(after["capabilities"]["sandbox"], "windows-acl-write", "{after}");
    assert_eq!(after["capabilities"]["sandbox_features"], json!({"read_deny":false,"write_deny":false,
        "multiple_write_roots":true,"enforcement":"partial"}));
    let later = exec("next-write", "Get-Content b/first.txt; Set-Content a/next.txt next -ErrorAction Stop; Set-Content b/next.txt denied -ErrorAction Stop", json!({"writable":[a,tmp],"read_denied":[b]})).await.unwrap();
    let body: Value = later.json().await.unwrap();
    assert!(body["output"].as_str().unwrap().contains("first"), "{body}");
    assert_ne!(body["exit_code"], 0, "{body}");
    assert!(a.join("next.txt").is_file() && !b.join("next.txt").exists());
    engine.stop().await;
}

#[tokio::test]
// @scenario rust-windows-sandbox-approval@14d869812a6b2526
// @scenario windows-device-shell@9eccc62aac11e19f
async fn approved_windows_bash_retains_its_frozen_scope_and_capabilities() {
    use http_body_util::{BodyExt, Full};
    use hyper::{Response, body::Bytes, server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;
    use std::sync::{Arc, Mutex};
    use tokio::{net::TcpListener, time::{Instant, sleep}};

    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let root = Path::new(root.to_str().unwrap().strip_prefix(r"\\?\").unwrap());
    let workspace = root.join("workspace");
    let a = workspace.join("a");
    let b = workspace.join("b");
    fs::create_dir_all(&a).unwrap();
    fs::create_dir_all(&b).unwrap();
    fs::write(b.join("readable.txt"), "read outside the write boundary").unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let turns = Arc::new(Mutex::new(Vec::<Value>::new()));
    let observed = Arc::clone(&turns);
    let serving = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let observed = Arc::clone(&observed);
            let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                let observed = Arc::clone(&observed);
                async move {
                    assert_eq!(request.uri().path(), "/v1/responses");
                    let bytes = request.into_body().collect().await?.to_bytes();
                    let first = {
                        let mut turns = observed.lock().unwrap();
                        turns.push(serde_json::from_slice(&bytes).unwrap());
                        turns.len() == 1
                    };
                    let event = |kind, body: Value| format!("event: {kind}\ndata: {body}\n\n");
                    let mut response = if first {
                        let command = "Get-Content -LiteralPath b/readable.txt -ErrorAction Stop; Set-Content a/allowed.txt approved -ErrorAction Stop; try { Set-Content b/blocked.txt forbidden -ErrorAction Stop; exit 3 } catch { Write-Output 'outside denied' }";
                        event("response.output_item.done", json!({"type":"response.output_item.done","output_index":0,
                            "item":{"type":"function_call","call_id":"windows-sandbox-approval","name":"Bash",
                                "arguments":json!({"command":command}).to_string()}}))
                    } else {
                        event("response.output_text.delta", json!({"type":"response.output_text.delta","delta":"Fixture done"}))
                    };
                    response.push_str(&event("response.completed", json!({"type":"response.completed","response":{"status":"completed"}})));
                    Ok::<_, hyper::Error>(Response::builder().header("content-type", "text/event-stream")
                        .body(Full::new(Bytes::from(response))).unwrap())
                }
            });
            let _ = http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(socket), service).await;
        }
    });
    struct StopModel(tokio::task::JoinHandle<()>);
    impl Drop for StopModel {
        fn drop(&mut self) { self.0.abort(); }
    }
    let _model = StopModel(serving);
    let engine = Engine::start(root, true, Some(json!({"profile_dir":root.join("runtime-profile"),
        "device_executable":fixture_device_binary::device_binary(),"scope":{
        "operations":["capabilities","file.stat","exec","process.status","process.log","process.wait","process.terminate"],
        "read_roots":[root],"write_roots":[root],"deny_roots":[],"allow_unsandboxed":false,
    }}))).await;
    let token = engine.register().await;
    let device_info = engine.post("/v1/devices/probe", Some(&token), json!({
        "authorization_context_id":"model-fixture-device-facts","capabilities_only":true,
        "workspace":{"id":"current","path":workspace,
            "device":{"id":"host-ref","type":"local","root":root}},
    })).await;
    let reported = &device_info["capabilities"];
    assert_eq!(reported["os"], "windows", "{device_info}");
    let shell = reported["shell"].as_str().unwrap();
    let syntax = reported["shell_syntax"].as_str().unwrap();
    let shell_name = shell.to_ascii_lowercase();
    assert!(shell_name.ends_with("powershell.exe") || shell_name.ends_with("pwsh.exe"));
    let started = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"windows-sandbox-approval-session"})).await;
    let session = started["session_id"].as_str().unwrap();
    let accepted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"windows-sandbox-approval-input","input":{"kind":"message","text":"Run the fixture command."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses","base_url":endpoint,"max_retries":0}],
            "devices":{"list":[{"id":"host-ref","type":"local","root":root}]},
            "workspaces":{"active":"current","list":[{"id":"current","path":workspace,"device":"host-ref"}]},
            "permission":{"presence":"attended","attitude":"cautious","description":"fixture Windows write scope",
                "paths":{"write":{"allow":["{workspace}/a","{tmp}"]},"read":{"deny":["{workspace}/b"]}},
                "rules":[{"tools":"Bash","agents":"*","match":{"command_contains":"a/allowed.txt"},"decision":"ask","reason":"authorize fixture writes"}]},
        },
    })).await;
    assert_eq!(accepted["status"], "accepted");
    let db = rusqlite::Connection::open_with_flags(root.join("fixture.db"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(2)).unwrap();
    let read = |kind: &str| -> Option<Value> {
        use rusqlite::OptionalExtension;
        let found: Option<String> = db.query_row("SELECT content FROM journal WHERE session_id=? AND type=? ORDER BY seq DESC LIMIT 1",
            [session, kind], |row| row.get(0)).optional().unwrap();
        found.map(|text| serde_json::from_str(&text).unwrap())
    };
    let wait = |kind: &'static str| {
        let read = &read;
        async move {
            let deadline = Instant::now() + BUDGET;
            loop {
                if let Some(fact) = read(kind) { return fact; }
                assert!(Instant::now() < deadline, "no {kind}; last tool result: {:?}", read("tool.ended"));
                sleep(Duration::from_millis(40)).await;
            }
        }
    };
    let approval = wait("approval.started").await;
    assert_eq!(approval["reviewer"], "user");
    let evidence = &approval["action"]["device_directories"]["host-ref"];
    assert_eq!(evidence["sandbox"], "windows-acl-write");
    assert_eq!(evidence["sandbox_features"], json!({"read_deny":false,"write_deny":false,"multiple_write_roots":true,"enforcement":"partial"}));
    let paths = &approval["action"]["bash_execution"]["sandbox_paths"];
    assert_eq!(paths["read_denied"], json!([]));
    assert_eq!(paths["write_denied"], json!([]));
    let writable = paths["writable"].as_array().unwrap();
    assert_eq!(writable.len(), 2);
    assert!(writable.iter().any(|path| path.as_str().unwrap().eq_ignore_ascii_case(&a.to_string_lossy().replace('\\', "/"))));
    assert!(writable.iter().any(|path| path.as_str().unwrap().contains("anywhere-device-tmp-")));
    assert!(read("tool.dispatched").is_none());
    assert!(!a.join("allowed.txt").exists());
    let responded = engine.post("/sessions/blocks/respond", Some(&token), json!({"session_id":session,"block_id":approval["block_id"],
        "response":{"kind":"approval","decision":"approved"}})).await;
    assert_eq!(responded["status"], "recorded");
    assert_eq!(wait("run.ended").await["outcome"], "completed");
    let ended = wait("tool.ended").await;
    assert_eq!(ended["outcome"], "completed", "{ended}");
    assert!(a.join("allowed.txt").is_file());
    assert!(!b.join("blocked.txt").exists());
    let requests = turns.lock().unwrap();
    let workspace_context = requests.first().unwrap()["input"].as_array().unwrap().iter()
        .filter_map(|item| item["content"].as_str())
        .find(|text| text.contains("## Current Workspace"))
        .expect("the model receives the workspace reminder");
    assert!(workspace_context.contains("OS: `windows`"), "{workspace_context}");
    // The model request serializes the reminder as XML text.
    let workspace_text = workspace_context.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&");
    assert!(workspace_text.contains(shell), "{workspace_context}");
    assert!(workspace_text.contains(syntax), "{workspace_context}");
    let output = requests.last().unwrap()["input"].to_string();
    drop(requests);
    assert!(output.contains("outside denied") && output.contains("read outside the write boundary"), "{output}");
    drop(db);
    engine.stop().await;
}
