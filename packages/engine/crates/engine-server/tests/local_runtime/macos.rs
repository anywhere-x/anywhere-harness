use std::{io, os::unix::fs::symlink, sync::Arc};

use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    net::TcpListener,
    sync::Mutex,
    task::JoinHandle,
    time::{Instant, sleep},
};

use super::*;

const FIXTURE: &str = "The process read this fixture: é中";
const SCOPED_DENIAL: &str = "private fixture body";
const OUTSIDE_DENIAL: &str = "outside fixture body";
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/WlkAAAAASUVORK5CYII=";

struct Model {
    base_url: String,
    seen: Arc<Mutex<Vec<Value>>>,
    task: JoinHandle<()>,
}

impl Model {
    async fn start() -> Self {
        Self::with_first_calls(vec![
            ("Read", json!({"path":"hello.txt"})),
            ("Read", json!({"path":"private.txt"})),
            ("Read", json!({"path":"alias.txt"})),
            ("Write", json!({"path":"write.txt", "content":"written through the Device"})),
            ("List", json!({"path":"public"})),
            ("Write", json!({"path":"other.txt", "content":"must stay forbidden"})),
            ("Read", json!({"path":"../outside.txt"})),
        ]).await
    }

    async fn with_first_calls(calls: Vec<(&'static str, Value)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let requests = seen.clone();
        let calls = Arc::new(calls);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let requests = requests.clone();
                let calls = calls.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| respond(request, requests.clone(), calls.clone()));
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self {
            base_url,
            seen,
            task,
        }
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn respond(
    request: Request<Incoming>,
    seen: Arc<Mutex<Vec<Value>>>,
    calls: Arc<Vec<(&'static str, Value)>>,
) -> io::Result<Response<Full<Bytes>>> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let bytes = request
        .into_body()
        .collect()
        .await
        .map_err(io::Error::other)?
        .to_bytes();
    let body = serde_json::from_slice::<Value>(&bytes).unwrap();
    let mut seen = seen.lock().await;
    seen.push(body);
    let mut response = String::new();
    if seen.len() == 1 {
        for (index, (name, args)) in calls.iter().enumerate() {
            response.push_str(&event("response.output_item.done", json!({"output_index":index,"item":{
                "type":"function_call","call_id":format!("local-call-{index}"),"name":name,"arguments":args.to_string(),
            }})));
        }
    } else {
        response.push_str(&event(
            "response.output_text.delta",
            json!({"delta":"Done"}),
        ));
    }
    response.push_str(&event(
        "response.completed",
        json!({"response":{"status":"completed"}}),
    ));
    Ok(Response::builder()
        .header("content-type", "text/event-stream")
        .body(Full::new(Bytes::from(response)))
        .unwrap())
}

fn event(kind: &str, mut body: Value) -> String {
    body["type"] = json!(kind);
    format!("event: {kind}\ndata: {body}\n\n")
}

async fn device_child(parent: u32) -> u32 {
    let child = Command::new("/usr/bin/pgrep")
        .args(["-P", &parent.to_string(), "-x", "anywhere-device"])
        .output()
        .await
        .unwrap();
    assert!(
        child.status.success(),
        "the fixture must own a real Device process"
    );
    String::from_utf8(child.stdout)
        .unwrap()
        .trim()
        .parse()
        .expect("one Device process")
}

// @scenario local-device-channel-recovery@7b1b528ca606f5d4
#[tokio::test]
async fn local_device_exit_is_logged_and_the_same_engine_recovers() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let mut engine = Engine::start(&root, true, Some(search_scope(&root))).await;
    let mut stderr = BufReader::new(engine.child.stderr.take().unwrap());
    let parent = engine.child.id().unwrap();
    let original = device_child(parent).await;
    let token = engine.register().await;
    assert_eq!(engine.identity(&token).await["available"], true);
    fs::write(root.join("marker.txt"), FIXTURE).unwrap();
    let workspace = json!({"id":"fixture-space","path":root,
        "device":{"id":"fixture-device","type":"local","root":root}});
    async fn read(engine: &Engine, token: &str, workspace: &Value) {
        let response = engine.http.post(format!("{}/v1/devices/files/read", engine.base_url))
            .bearer_auth(token)
            .json(&json!({
                "authorization_context_id":"fixture-recovery", "workspace":workspace, "path":"marker.txt",
            }))
            .send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.text().await.unwrap(), FIXTURE);
    }
    read(&engine, &token, &workspace).await;

    assert!(Command::new("/bin/kill").args(["-KILL", &original.to_string()])
        .status().await.unwrap().success());
    let diagnostics = timeout(BUDGET, async {
        let mut diagnostics = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(stderr.read_line(&mut line).await.unwrap(), 0, "{diagnostics}");
            diagnostics.push_str(&line);
            if line.contains("local_device_recovered") {
                return diagnostics;
            }
        }
    }).await.unwrap();
    assert!(diagnostics.contains("reason=reply_header_UnexpectedEof")
        || diagnostics.contains("reason=child_exit"), "{diagnostics}");
    assert!(diagnostics.contains(&format!("local_device_exit pid={original} status=")), "{diagnostics}");
    let replacement = device_child(parent).await;
    assert_ne!(original, replacement);
    assert_eq!(engine.child.id(), Some(parent));
    assert_eq!(engine.identity(&token).await["available"], true);
    read(&engine, &token, &workspace).await;
    engine.stop().await;
    assert!(!Command::new("/bin/ps").args(["-p", &replacement.to_string(), "-o", "pid="])
        .output().await.unwrap().status.success());
}

fn search_scope(root: &Path) -> Value {
    json!({"profile_dir":root.join("runtime-profile"),
        "device_executable":fixture_device_binary::device_binary(),"scope":{
        "operations":["file.stat","file.read","search"],
        "read_roots":[root],"write_roots":[],"deny_roots":[],"allow_unsandboxed":false,
    }})
}

// @scenario local-search-result-budget@f55e310dc50bdbfe
#[tokio::test]
async fn large_local_search_keeps_the_same_device_for_another_session() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    fs::write(root.join("hits.txt"), format!("fixture-match {}\n", "x".repeat(1200)).repeat(240)).unwrap();
    fs::write(root.join("marker.txt"), FIXTURE).unwrap();
    let engine = Engine::start(&root, true, Some(search_scope(&root))).await;
    let device = device_child(engine.child.id().unwrap()).await;
    let token = engine.register().await;
    let database = rusqlite::Connection::open_with_flags(root.join("fixture.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();

    for (tool, args, expected) in [
        ("Grep", json!({"pattern":"fixture-match","path":"hits.txt","head_limit":300}), "fixture-match"),
        ("Read", json!({"path":"marker.txt"}), FIXTURE),
    ] {
        let model = Model::with_first_calls(vec![(tool, args)]).await;
        let created = engine.post("/sessions/create", Some(&token),
            json!({"main_agent_id":"m","request_id":format!("create-{tool}")})).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant","model_policy":{"model_id":"fixture-model"},"tools":[tool]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model.base_url,"max_retries":0,"input_types":["text/plain"],
                "context_window_tokens":32768,"max_tokens":1024}],
            "devices":{"list":[{"id":"device","type":"local","root":root}]},
            "workspaces":{"active":"workspace","list":[{"id":"workspace","path":root,"device":"device"}]},
            "permission":{"preset":"workspace_default","presence":"attended","attitude":"cautious"}
        });
        let receipt = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":format!("input-{tool}"),
            "input":{"kind":"message","text":"fixture"},"config":config,
        })).await;
        assert_eq!(receipt["status"], "accepted");
        let result: Value = timeout(BUDGET, async {
            loop {
                let result = database.query_row(
                    "SELECT content FROM journal WHERE session_id=?1 AND type='tool.ended'",
                    [session], |row| row.get::<_, String>(0),
                );
                match result {
                    Ok(content) => break serde_json::from_str(&content).unwrap(),
                    Err(rusqlite::Error::QueryReturnedNoRows) => sleep(Duration::from_millis(10)).await,
                    Err(error) => panic!("{error}"),
                }
            }
        }).await.unwrap();
        assert_eq!(result["outcome"], "completed", "{tool}: {result}");
        assert!(result["message"]["content"].as_str().unwrap().contains(expected));
        assert_eq!(device_child(engine.child.id().unwrap()).await, device);
    }
    engine.stop().await;
}

/// Read committed snapshots until one satisfies the predicate or the deadline expires.
async fn read_snapshot(
    stream: &mut reqwest::Response,
    body: &mut Vec<u8>,
    seen: &mut Vec<String>,
    predicate: impl Fn(&Value) -> bool,
) -> Option<Value> {
    timeout(BUDGET, async {
        loop {
            if let Some(end) = body.windows(2).position(|slice| slice == b"\n\n") {
                let raw: Vec<_> = body.drain(..end + 2).collect();
                let text = String::from_utf8_lossy(&raw).into_owned();
                seen.push(text.clone());
                if !text.lines().any(|line| line == "event: update") {
                    continue;
                }
                let data = text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
                let update: Value = serde_json::from_str(data).unwrap();
                if let Some(snapshot) = update.get("snapshot").filter(|snapshot| predicate(snapshot)) {
                    return Some(snapshot.clone());
                }
            } else {
                body.extend_from_slice(&stream.chunk().await.unwrap().expect("the observation stream stays open"));
            }
        }
    })
    .await
    .ok()
    .flatten()
}

// @proves PM-24 SV-12
/// A Bash call that asks to leave the sandbox is "unsure" (PM-24), not a refusal: attended and
/// cautious it parks on a human approval carrying the model's own escape reason, the pending
/// snapshot (SV-12) announces it when the approval starts and retracts it when the approval ends,
/// and the approved command then really runs.
#[tokio::test]
async fn a_sandbox_escape_asks_a_human_and_the_pending_snapshot_follows_the_approval() {
    /// The journal facts written so far, for diagnosing a parked or lost fixture.
    async fn facts(database: &Path) -> Vec<Value> {
        let db = rusqlite::Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut statement = db.prepare("SELECT type, content FROM journal ORDER BY seq").unwrap();
        statement.query_map([], |row| Ok(json!({"type": row.get::<_, String>(0)?, "content": row.get::<_, String>(1)?})))
            .unwrap().map(Result::unwrap).collect()
    }

    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let workspace = root.join("workspace");
    fs::create_dir_all(&workspace).unwrap();
    let profile = root.join("runtime-profile");
    // Bash on a Local Device needs the full shell operation set and an unrestricted POSIX file scope
    // (both root lists name `/`); the write boundary is then the permission's own allowlist. The
    // Device itself permits leaving the sandbox, so whether this call may is the permission's call.
    let local_runtime = json!({"profile_dir":profile,
        "device_executable":fixture_device_binary::device_binary(), "scope":{
        "operations":["file.stat","exec","process.status","process.log","process.wait","process.terminate"],
        "read_roots":["/"], "write_roots":["/"], "deny_roots":[], "allow_unsandboxed":true,
    }});
    let engine = Engine::start(&root, true, Some(local_runtime)).await;
    let token = engine.register().await;
    let created = engine
        .post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"escape-fixture"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    // The fixture's client caps a whole request at BUDGET; an observation stream outlives that, so
    // it gets a client without a total timeout and bounds each read itself instead.
    let observe = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .unwrap();
    let opening = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session,"agent_id":"m"})).await;
    assert_eq!(opening["snapshot"]["pending_blocks"], json!([]), "nothing is pending before the call");
    let mut stream = observe.post(format!("{}/sessions/updates/subscribe", engine.base_url)).bearer_auth(token.as_str())
        .json(&json!({
            "session_id":session,"agent_id":"m","observation_cursor":opening["observation_cursor"],
        })).send().await.unwrap().error_for_status().unwrap();
    let mut buffer = Vec::new();
    let mut seen = Vec::new();

    // Round one asks for the escape; every later round answers with plain text so the run settles.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut round = 0;
        while let Ok((socket, _)) = listener.accept().await {
            round += 1;
            let first = round == 1;
            tokio::spawn(async move {
                let (mut reader, mut writer) = socket.into_split();
                let mut raw = Vec::new();
                let mut byte = [0u8; 1];
                loop {
                    if reader.read_exact(&mut byte).await.unwrap() == 0 { return; }
                    raw.push(byte[0]);
                    if raw.ends_with(b"\r\n\r\n") { break; }
                }
                let head = String::from_utf8_lossy(&raw).into_owned();
                let length: usize = head.lines().filter_map(|l| l.split_once(':'))
                    .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse().ok())
                    .unwrap_or_else(|| panic!("model request head has no content-length: {head}"));
                let mut body = vec![0u8; length];
                reader.read_exact(&mut body).await.unwrap();
                let arguments = json!({
                    "command":"printf escaped > escaped.txt", "intent":"write the escape marker",
                    "sandbox_escape_reason":"the marker lives outside the sandbox profile",
                });
                let (calls, text) = if first {
                    (json!([{"type":"function_call","call_id":"escape-call","name":"Bash","arguments":arguments.to_string()}]), None)
                } else {
                    (json!([]), Some("Done"))
                };
                let mut sse = String::new();
                for (index, call) in calls.as_array().unwrap().iter().enumerate() {
                    sse.push_str(&event("response.output_item.done", json!({"output_index":index,"item":call})));
                }
                if let Some(text) = text {
                    sse.push_str(&event("response.output_text.delta", json!({"delta":text})));
                }
                sse.push_str(&event("response.completed", json!({"response":{"status":"completed"}})));
                writer.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
                for chunk in sse.split("\n\n").filter(|part| !part.is_empty()) {
                    let payload = format!("{chunk}\n\n");
                    writer.write_all(format!("{:x}\r\n{}\r\n", payload.len(), payload).as_bytes()).await.unwrap();
                }
                writer.write_all(b"0\r\n\r\n").await.unwrap();
            });
        }
    });
    let marker = workspace.join("escaped.txt");
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"escape-request",
        "input":{"kind":"message","text":"write the escape marker"}, "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":base_url,"max_retries":0,"input_types":["text/plain"]}],
            "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":workspace,"device":"workspace-device"}]},
            "permission":{"preset":"workspace_default","presence":"attended","attitude":"cautious","description":"escape fixture"},
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"escape-request"}));

    // The approval starts: the snapshot names the escape as the heavier decision, in the model's words.
    let parked = read_snapshot(&mut stream, &mut buffer, &mut seen, |snapshot| snapshot["pending_blocks"].as_array().is_some_and(|items| !items.is_empty())).await;
    let journal = facts(&root.join("fixture.db")).await;
    let parked = parked.unwrap_or_else(|| panic!("no pending frame arrived; frames={seen:#?}; journal: {journal:#?}"));
    let item = &parked["pending_blocks"][0];
    assert_eq!(item["kind"], "approval");
    assert_eq!(item["call_id"], "escape-call");
    assert_eq!(item["agent_id"], "m");
    assert!(item["block_id"].as_str().unwrap().starts_with("b-"));
    assert!(item["deadline"].is_number());
    let status = engine.post("/sessions/status/read", Some(&token), json!({"session_ids":[session]})).await;
    let status = &status["items"][0];
    assert_eq!(status["summary"], parked["status_summary"]);
    assert_eq!(status["summary"]["attention"], json!([
        {"agent_id":"m","block_id":item["block_id"],"kind":"approval"}
    ]));
    assert_eq!(item["reason"]["source"], "command");
    assert_eq!(item["reason"]["code"], "sandbox_escape");
    // Every `Ask` basis carries `verdict`: the AI review anchor reads it to accept the approval, and an
    // escalated command written without it ends "无法验证原审批历史" instead of being reviewed.
    assert_eq!(item["reason"]["decision"], "ask");
    assert_eq!(item["reason"]["verdict"], "ask");
    assert_eq!(
        item["reason"]["reason"],
        "requesting to run outside the sandbox: the marker lives outside the sandbox profile"
    );
    let request = &item["request"];
    assert_eq!(request["escalated"], true);
    assert_eq!(request["question"]["kind"], "bash_escape");
    assert_eq!(request["question"]["params"]["intent"], "the marker lives outside the sandbox profile");
    assert_eq!(request["basis"]["code"], "sandbox_escape");
    assert_eq!(
        request["why_text"],
        "requesting to run outside the sandbox: the marker lives outside the sandbox profile"
    );
    assert_eq!(request["tool"]["name"], "Bash");
    assert_eq!(request["tool"]["arguments"]["command"], "printf escaped > escaped.txt");
    let text = parked.to_string();
    for private in ["runtime_instance_id", "shell_claims", "device_directories"] {
        assert!(!text.contains(private), "{private} must not travel in the pending snapshot");
    }
    // Parked on the human: nothing has run yet.
    assert!(!marker.exists(), "the escape must not run before it is approved");

    // The human approves; the same stream retracts the item in the frame that ends the approval.
    let block_id = item["block_id"].as_str().unwrap().to_owned();
    let approved = engine.post("/sessions/blocks/respond", Some(&token), json!({
        "session_id":session,"block_id":block_id,"response":{"kind":"approval","decision":"approved"},
    })).await;
    assert_eq!(approved, json!({"status":"recorded","block_id":block_id}));
    let retracted = read_snapshot(&mut stream, &mut buffer, &mut seen, |snapshot| snapshot["pending_blocks"] == json!([])).await;
    let journal = facts(&root.join("fixture.db")).await;
    let retracted = retracted.unwrap_or_else(|| panic!("no retraction frame arrived; frames={seen:#?}; journal: {journal:#?}"));
    let parked_rev = parked["agents"][0]["rev"].as_i64().unwrap();
    assert!(retracted["agents"][0]["rev"].as_i64().unwrap() > parked_rev, "the retraction is a newer revision");
    let terminal = wait_for_terminal(&root.join("fixture.db")).await;
    assert_eq!(terminal["outcome"], "completed", "the approved escape finishes the run: {terminal}");
    match fs::read_to_string(&marker) {
        Ok(text) => assert_eq!(text, "escaped", "the approved command really ran"),
        Err(error) => {
            let journal = facts(&root.join("fixture.db")).await;
            let written: Vec<String> = fs::read_dir(&workspace).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
            panic!("the approved command left no marker ({error}); workspace has {written:?}; tool facts: {:#?}",
                journal.iter().filter(|fact| matches!(fact["type"].as_str(), Some("tool.dispatched" | "tool.ended" | "approval.ended"))).collect::<Vec<_>>())
        }
    }
    let status = engine.post("/sessions/status/read", Some(&token), json!({"session_ids":[session]})).await;
    assert_eq!(status["items"][0]["summary"]["attention"], json!([]), "a resolved approval clears sidebar attention");
    drop(stream);
    engine.stop().await;
    server.abort();
}

async fn wait_for_approval(database: &Path) -> String {
    let db = rusqlite::Connection::open_with_flags(
        database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let deadline = Instant::now() + BUDGET;
    loop {
        match db.query_row(
            "SELECT content FROM journal WHERE type='approval.started' LIMIT 1",
            [],
            |row| row.get::<_, String>(0),
        ) {
            Ok(content) => {
                let value: Value = serde_json::from_str(&content).unwrap();
                return value["block_id"].as_str().unwrap().to_owned();
            }
            Err(rusqlite::Error::QueryReturnedNoRows) if Instant::now() < deadline => {
                let ended: bool = db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM journal WHERE type='run.ended')",
                    [], |row| row.get(0),
                ).unwrap();
                assert!(!ended, "fixture Run ended before approval");
                sleep(Duration::from_millis(50)).await
            }
            Err(error) => panic!("fixture approval never parked: {error}"),
        }
    }
}

async fn wait_for_terminal(database: &Path) -> Value {
    let db = rusqlite::Connection::open_with_flags(
        database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let deadline = Instant::now() + BUDGET;
    loop {
        match db.query_row(
            "SELECT content FROM journal WHERE type='run.ended'",
            [],
            |row| row.get::<_, String>(0),
        ) {
            Ok(result) => return serde_json::from_str(&result).unwrap(),
            Err(rusqlite::Error::QueryReturnedNoRows) if Instant::now() < deadline => {
                sleep(Duration::from_millis(50)).await
            }
            Err(error) => panic!("fixture Run did not settle: {error}"),
        }
    }
}

async fn verify_raw_device_read(workspace: &Path, outside: &Path) {
    let executable =
        Path::new(env!("CARGO_BIN_EXE_anywhere-engine")).with_file_name("anywhere-device");
    let mut raw = Command::new(executable)
        .arg("local-ipc")
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = raw.stdin.take().unwrap();
    let mut output = raw.stdout.take().unwrap();
    let ready = read_reply(&mut output).await;
    assert_eq!(ready["type"], "ready");
    assert_eq!(ready["max_file_write_bytes"], 20 * 1024 * 1024);
    // v2 requires the five-key identity on every ordinary request. This
    // probe speaks for itself as a Direct context: no product, no Run.
    let request = json!({"protocol_version":ready["protocol_version"],
        "runtime_instance_id":ready["runtime_instance_id"], "request_id":"raw-read",
        "operation":"file.read",
        "auth_identity":{"kind":"direct_device", "product_id":null,
            "session_id":null, "agent_id":null,
            "authorization_context_id":"raw-fixture-context"},
        "params":{"root":workspace,"path":outside,"offset":0,"length":1024}}).to_string();
    input.write_u32(request.len() as u32).await.unwrap();
    input.write_all(request.as_bytes()).await.unwrap();
    input.flush().await.unwrap();
    let reply = read_reply(&mut output).await;
    assert_eq!(reply["state"], "completed");
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(reply["result"]["data_b64"].as_str().unwrap())
        .unwrap();
    assert_eq!(bytes, OUTSIDE_DENIAL.as_bytes());
    drop(input);
    assert!(
        timeout(BUDGET, raw.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

async fn read_reply(output: &mut (impl tokio::io::AsyncRead + Unpin)) -> Value {
    timeout(BUDGET, async {
        let length = output.read_u32().await.unwrap();
        assert!((1..=32 * 1024).contains(&length));
        let mut frame = vec![0; length as usize];
        output.read_exact(&mut frame).await.unwrap();
        serde_json::from_slice(&frame).unwrap()
    })
    .await
    .unwrap()
}

async fn verify_image_size_limit(
    engine: &Engine,
    token: &str,
    session_id: &Value,
    config: &Value,
    workspace: &Path,
) {
    use anywhere_engine_store::store::MAX_USER_IMAGE_BYTES;
    use base64::engine::general_purpose::STANDARD;
    use sha2::Digest;

    let mut image = STANDARD.decode(PNG).unwrap();
    image.resize(MAX_USER_IMAGE_BYTES as usize + 1, 0xa5);
    let rejected = engine
        .http
        .post(format!("{}/sessions/inputs/submit", engine.base_url))
        .bearer_auth(token)
        .json(
            &json!({"session_id":session_id,"request_id":"oversized-image",
            "input":{"kind":"message","text":"reject this upload",
                "images":[{"media_type":"image/png","data":STANDARD.encode(&image)}]},
            "config":config}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        rejected.json::<Value>().await.unwrap()["error"]["code"],
        "INVALID_ARGUMENT"
    );
    assert!(
        !workspace
            .join(format!("media/{:x}.png", Sha256::digest(&image)))
            .exists()
    );

    image.pop();
    let reply = engine
        .post(
            "/sessions/inputs/submit",
            Some(token),
            json!({
                "session_id":session_id,"request_id":"maximum-image",
                "input":{"kind":"message","text":"admit this upload",
                    "images":[{"media_type":"image/png","data":STANDARD.encode(&image)}]},
                "config":config,
            }),
        )
        .await;
    assert_eq!(reply, json!({"status":"accepted","request_id":"maximum-image"}));
    let image_path = workspace.join(format!("media/{:x}.png", Sha256::digest(&image)));
    assert_eq!(fs::read(image_path).unwrap(), image);
}

async fn product_mutation(
    engine: &Engine,
    token: &str,
    workspace: &Value,
    operation: &str,
    params: Value,
) -> (StatusCode, Value) {
    let mut request =
        json!({"authorization_context_id":"fixture-product-context", "workspace":workspace});
    request
        .as_object_mut()
        .unwrap()
        .extend(params.as_object().unwrap().clone());
    let builder = engine
        .http
        .post(format!("{}/v1/devices/files/{operation}", engine.base_url))
        .bearer_auth(token);
    let reply = if operation == "write" {
        const BOUNDARY: &str = "anywhere-entry-fixture";
        let body = format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"meta\"\r\nContent-Type: application/json\r\n\r\n{request}\r\n--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"content\"\r\nContent-Type: application/octet-stream\r\n\r\nnew fixture bytes\r\n--{BOUNDARY}--\r\n");
        builder.header(reqwest::header::CONTENT_TYPE, format!("multipart/form-data; boundary={BOUNDARY}")).body(body)
    } else {
        builder.json(&request)
    }.send().await.unwrap();
    (reply.status(), reply.json().await.unwrap())
}

#[tokio::test]
async fn product_local_entry_mutations_preserve_links_and_deny_protected_subtrees() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let workspace = root.join("workspace");
    let guarded = workspace.join("guarded");
    let protected = guarded.join("protected");
    let outside = root.join("outside");
    fs::create_dir_all(&protected).unwrap();
    fs::create_dir(&outside).unwrap();
    let outside_file = outside.join("untouched.txt");
    fs::write(&outside_file, b"outside fixture").unwrap();
    fs::write(protected.join("evidence.txt"), b"protected fixture").unwrap();
    fs::create_dir(workspace.join("move-source")).unwrap();
    symlink(&outside, workspace.join("outside-parent")).unwrap();
    symlink(&outside_file, workspace.join("allowed-entry")).unwrap();
    let missing = workspace.join("must-stay-missing.txt");
    symlink(&missing, workspace.join("occupied-name")).unwrap();

    let settings = json!({"profile_dir":root.join("runtime-profile"),
        "device_executable":fixture_device_binary::device_binary(),"scope":{
        "operations":["file.stat","file.write","file.mkdir","file.delete","file.move"],
        "read_roots":[workspace],"write_roots":[workspace],"deny_roots":[protected],"allow_unsandboxed":false,
    }});
    let engine = Engine::start(&root, true, Some(settings)).await;
    let token = engine.register().await;
    let declared = json!({"id":"fixture-space","path":workspace,
        "device":{"id":"fixture-device","type":"local","root":workspace}});
    let probe = engine
        .post(
            "/v1/devices/probe",
            Some(&token),
            json!({"authorization_context_id":"fixture-product-context", "workspace":declared}),
        )
        .await;
    assert_eq!(probe["reachable"], true);
    assert!(probe["capabilities"].get("kind").is_none());
    for section in ["capabilities", "system_info"] {
        assert_eq!(probe[section]["shell"], "");
        assert!(probe[section].get("shell_syntax").is_none());
    }

    let (status, created) = product_mutation(
        &engine,
        &token,
        &declared,
        "mkdir",
        json!({"path":"created;directory/nested"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected mkdir receipt: {created}");
    assert_eq!(created["status"], "created");
    assert!(workspace.join("created;directory/nested").is_dir());

    let shell_attempt = engine
        .http
        .post(format!("{}/v1/devices/exec", engine.base_url))
        .bearer_auth(&token)
        .json(&json!({
            "authorization_context_id":"fixture-product-context", "workspace":declared,
            "command":"printf fixture > command-ran.txt", "cwd":workspace,
            "request_id":"arbitrary-command", "apply_sandbox":false,
        }))
        .send()
        .await
        .unwrap();
    let refusal: Value = shell_attempt.json().await.unwrap();
    assert_eq!(refusal["error"], "DEVICE_UNSUPPORTED", "{refusal}");
    assert_eq!(refusal["dispatch_stage"], "not_sent");
    assert_eq!(refusal["result_certainty"], "not_executed");
    assert!(!workspace.join("command-ran.txt").exists());

    let (status, conflict) = product_mutation(
        &engine,
        &token,
        &declared,
        "write",
        json!({"path":"occupied-name","request_id":"exclusive-entry","create_new":true}),
    )
    .await;
    assert!(
        status.is_client_error(),
        "unexpected exclusive write receipt: {conflict}"
    );
    assert_eq!(conflict["error"], "FILE_CONFLICT");
    assert_eq!(conflict["dispatch_stage"], "sent");
    assert_eq!(conflict["result_certainty"], "not_executed");
    assert_eq!(
        fs::read_link(workspace.join("occupied-name")).unwrap(),
        missing
    );
    assert!(!missing.exists());

    let (status, moved) = product_mutation(
        &engine,
        &token,
        &declared,
        "move",
        json!({"from":"allowed-entry","to":"moved-entry","request_id":"move-entry"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected move receipt: {moved}");
    assert_eq!(
        fs::read_link(workspace.join("moved-entry")).unwrap(),
        outside_file
    );
    assert!(fs::symlink_metadata(workspace.join("allowed-entry")).is_err());
    let (status, deleted) = product_mutation(
        &engine,
        &token,
        &declared,
        "delete",
        json!({"path":"moved-entry"}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected delete receipt: {deleted}"
    );
    assert_eq!(deleted["deleted"], true);
    assert!(fs::symlink_metadata(workspace.join("moved-entry")).is_err());

    for (operation, params) in [
        ("delete", json!({"path":"outside-parent/untouched.txt"})),
        ("delete", json!({"path":"guarded"})),
        (
            "move",
            json!({"from":"guarded","to":"renamed","request_id":"protected-source"}),
        ),
        (
            "move",
            json!({"from":"move-source","to":"guarded","overwrite":true,"request_id":"protected-target"}),
        ),
    ] {
        let (status, denied) =
            product_mutation(&engine, &token, &declared, operation, params).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "unexpected {operation} receipt: {denied}"
        );
        assert_eq!(denied["error"], "PERMISSION_DENIED");
        assert_eq!(denied["dispatch_stage"], "not_sent");
        assert_eq!(denied["result_certainty"], "not_executed");
    }
    assert_eq!(fs::read(outside_file).unwrap(), b"outside fixture");
    assert_eq!(
        fs::read(protected.join("evidence.txt")).unwrap(),
        b"protected fixture"
    );
    assert!(workspace.join("move-source").is_dir());
    assert!(!workspace.join("renamed").exists());
    engine.stop().await;
}

// @proves PM-22 PM-24 DV-27
// @scenario write-outside-scope-approval@ef5d6d6eb73c9f05
/// A write outside `write.allow` on a Local Device is "unsure" (PM-22) and
/// goes to the PM-24 disposition table: attended cautious asks the user,
/// unattended cautious rejects with the disposition reason, and neither
/// hits the old flat "explicit permission rule" denial.
#[tokio::test]
async fn local_out_of_scope_write_follows_the_disposition_table() {
    for (presence, expects_approval, expected_text) in [
        ("attended", true, "no approver is available"),
        ("unattended", false, "no approver is available"),
    ] {
        // The native Device declares the account's temporary directory in
        // {tmp}. Keep the fixture outside that directory and its workspace.
        let directory = tempfile::tempdir_in("/private/tmp").unwrap();
        let root = fs::canonicalize(directory.path()).unwrap();
        let workspace = root.join("workspace");
        fs::create_dir_all(&workspace).unwrap();
        let outside = root.join("outside.txt");
        let profile = root.join("runtime-profile");
        let local_runtime = json!({"profile_dir":profile,
            "device_executable":fixture_device_binary::device_binary(), "scope":{
            "operations":["file.stat","file.read","file.list","file.write"],
            "read_roots":[&root], "write_roots":[&root], "deny_roots":[], "allow_unsandboxed":true,
        }});
        let engine = Engine::start(&root, true, Some(local_runtime)).await;
        let token = engine.register().await;
        let created = engine
            .post("/sessions/create", Some(&token),
                json!({"main_agent_id":"m","request_id":"fixture-session"}))
            .await;
        // A dedicated scripted model: round one asks for the out-of-scope
        // write, every later round answers with plain text so the run can
        // settle once the approval resolves (or immediately on rejection).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen_requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let collector = seen_requests.clone();
        let write_arguments = json!({"path":outside,"content":"out"}).to_string();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let collector = collector.clone();
                let write_arguments = write_arguments.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut socket = socket;
                    let (mut reader, mut writer) = socket.split();
                    // Read until the end of the HTTP head.
                    let mut raw = Vec::new();
                    let mut byte = [0u8; 1];
                    loop {
                        if reader.read_exact(&mut byte).await.unwrap() == 0 { return; }
                        raw.push(byte[0]);
                        if raw.ends_with(b"\r\n\r\n") { break; }
                    }
                    let head = String::from_utf8_lossy(&raw).to_string();
                    let length: usize = head
                        .lines()
                        .filter_map(|l| l.split_once(':'))
                        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, value)| value.trim().parse().ok())
                        .unwrap_or_else(|| panic!("model request head has no content-length: {head}"));
                    assert!(length > 0, "model request head: {head}");
                    let mut buffer = vec![0u8; length];
                    reader.read_exact(&mut buffer).await.unwrap();
                    let body: Value = serde_json::from_slice(&buffer)
                        .unwrap_or_else(|error| panic!("model body parse ({length} bytes): {error}: {}", String::from_utf8_lossy(&buffer)));
                    collector.lock().await.push(body.clone());
                    let (calls, text) = if collector.lock().await.len() == 1 {
                        (json!([{"type":"function_call","call_id":"outside-write","name":"Write","arguments":write_arguments}]), None)
                    } else {
                        (json!([]), Some("Done"))
                    };
                    let mut sse = String::new();
                    for (index, call) in calls.as_array().unwrap().iter().enumerate() {
                        sse.push_str(&format!("event: response.output_item.done\ndata: {}\n\n",
                            serde_json::json!({"output_index":index, "item":call})));
                    }
                    if let Some(text) = text {
                        sse.push_str(&format!("event: response.output_text.delta\ndata: {}\n\n",
                            serde_json::json!({"delta":text})));
                    }
                    sse.push_str(&format!("event: response.completed\ndata: {}\n\n",
                        serde_json::json!({"type":"response.completed","response":{"status":"completed"}})));
                    let body = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n");
                    writer.write_all(body.as_bytes()).await.unwrap();
                    for chunk in sse.split("\n\n").filter(|part| !part.is_empty()) {
                        let payload = format!("{chunk}\n\n");
                        let frame = format!("{:x}\r\n{}\r\n", payload.len(), payload);
                        writer.write_all(frame.as_bytes()).await.unwrap();
                    }
                    writer.write_all(b"0\r\n\r\n").await.unwrap();
                });
            }
        });
        let model = Model { base_url, seen: seen_requests, task: server };
        let config = json!({
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Write"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model.base_url,"max_retries":0,"input_types":["text/plain"]}],
            "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
            "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":workspace,"device":"workspace-device"}]},
            "permission":{"preset":"workspace_default","presence":presence, "attitude":"cautious",
                "description":"disposition fixture"},
        });
        let receipt = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":created["session_id"],"request_id":"outside-write",
            "input":{"kind":"message","text":"write outside"},"config":config,
        })).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":"outside-write"}));
        // The unattended case settles with the disposition rejection.
        // The attended case parks on a human approval block and would
        // never settle on its own — check the parked block directly.
        if !expects_approval {
            let terminal = wait_for_terminal(&root.join("fixture.db")).await;
            assert_eq!(terminal["outcome"], "completed", "unattended path: {terminal}");
        } else {
            wait_for_approval(&root.join("fixture.db")).await;
        }
        let replies = model.seen.lock().await;
        assert!(!replies.is_empty(), "the model saw no request");
        let followup = replies.iter().rev().find(|request| {
            request["input"].as_array().is_some_and(|items| {
                items.iter().any(|item| item["type"] == "function_call_output")
            })
        });
        let denial = followup
            .and_then(|request| request["input"].as_array())
            .and_then(|outputs| {
                outputs.iter().find_map(|item| {
                    (item["type"] == "function_call_output")
                        .then(|| item["output"].as_str().unwrap().to_owned())
                })
            });
        if expects_approval {
            // Attended: the call waits for a human; the run only ends after
            // the harness answers, so here the denial text must be absent
            // and the journal carries an approval block instead.
            let db = rusqlite::Connection::open_with_flags(
                &root.join("fixture.db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            ).unwrap();
            let parked: i64 = db.query_row(
                "SELECT COUNT(*) FROM journal WHERE type='approval.started'",
                [], |row| row.get(0),
            ).unwrap();
            assert!(parked >= 1, "attended out-of-scope write must ask first");
        } else {
            let denial = denial.expect("the rejected Write outcome");
            assert!(denial.contains(expected_text), "disposition rejection: {denial}");
            assert!(!denial.contains("explicit permission rule"), "{denial}");
        }
        assert!(!outside.exists(), "the write must wait for approval or be rejected");
        drop(replies);
        model.seen.lock().await.clear();
        engine.stop().await;
    }
}

#[tokio::test]
async fn authenticated_local_tools_enforce_engine_scope_and_reap_the_real_device() {
    let directory = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(directory.path()).unwrap();
    let workspace = root.join("workspace");
    fs::create_dir_all(workspace.join("public")).unwrap();
    fs::write(workspace.join("public/visible.txt"), b"public fixture").unwrap();
    fs::write(workspace.join("hello.txt"), FIXTURE).unwrap();
    fs::write(workspace.join("private.txt"), SCOPED_DENIAL).unwrap();
    let outside = root.join("outside.txt");
    fs::write(&outside, OUTSIDE_DENIAL).unwrap();
    symlink(&outside, workspace.join("alias.txt")).unwrap();
    verify_raw_device_read(&workspace, &outside).await;
    let profile = root.join("runtime-profile");
    let local_runtime = json!({"profile_dir":profile,
        "device_executable":fixture_device_binary::device_binary(), "scope":{
        "operations":["file.stat","file.read","file.list","file.write","mcp.call"],
        "read_roots":[workspace],"write_roots":[workspace],"deny_roots":[],"allow_unsandboxed":true,
    }});
    let engine = Engine::start(&root, true, Some(local_runtime)).await;
    let device = device_child(engine.child.id().unwrap()).await;
    let token = engine.register().await;
    assert_eq!(
        engine.identity(&token).await,
        json!({"allowed":true,"runtime_bound":true,"available":true})
    );
    let created = engine
        .post(
            "/sessions/create",
            Some(&token),
            json!({"main_agent_id":"m","request_id":"fixture-session"}),
        )
        .await;
    let model = Model::start().await;
    let config = json!({
        "agent":{"name":"assistant","model_policy":{"model_id":"fixture-model"},"tools":["Read","List","Write"]},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
            "base_url":model.base_url,"max_retries":0,"input_types":["text/plain","image/png"],
            "context_window_tokens":32768,"max_tokens":1024}],
        "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
        "workspaces":{"active":"fixtures","list":[{"id":"fixtures","path":workspace,"device":"workspace-device"}]},
        "permission":{"presence":"unattended","attitude":"cautious","description":"Use the scoped fixture",
            "paths":{"write":{"allow":["{workspace}/write.txt"]},"read":{"deny":["{workspace}/private.txt"]}}},
    });
    let receipt = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":created["session_id"],"request_id":"fixture-local-tools",
        "input":{"kind":"message","text":"","images":[{"media_type":"image/png","data":PNG}]},
        "config":config,
    })).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"fixture-local-tools"}));
    assert_eq!(
        wait_for_terminal(&root.join("fixture.db")).await["outcome"],
        "completed"
    );
    let seen = model.seen.lock().await;
    assert_eq!(seen.len(), 2);
    assert!(
        seen[0]
            .to_string()
            .contains(&format!("data:image/png;base64,{PNG}"))
    );
    let image = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let image_path = workspace.join(format!(
        "media/{:x}.png",
        <Sha256 as sha2::Digest>::digest(&image)
    ));
    assert_eq!(fs::read(&image_path).unwrap(), image);
    let db = rusqlite::Connection::open_with_flags(
        root.join("fixture.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let leaked: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM journal WHERE instr(content, ?1) > 0",
            [PNG],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(leaked, 0);
    assert_eq!(
        seen[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["Read", "List", "apply_patch"]
    );
    let replies = seen[1]["input"].as_array().unwrap();
    let output = |id: &str| {
        replies
            .iter()
            .find(|item| item["type"] == "function_call_output" && item["call_id"] == id)
            .and_then(|item| item["output"].as_str())
            .unwrap()
    };
    assert!(output("local-call-0").contains(FIXTURE));
    assert!(output("local-call-1").contains("path rule denies"));
    assert!(output("local-call-2").contains("PERMISSION_DENIED"));
    assert_eq!(output("local-call-3").split_once('>').unwrap().1, "written</tool-result>");
    assert!(output("local-call-4").contains("visible.txt"));
    // PM-24: the out-of-scope write is "unsure"; unattended cautious
    // rejects it with the disposition reason instead of the old flat
    // "explicit permission rule" denial.
    assert!(output("local-call-5").contains("no approver is available"));
    assert!(output("local-call-6").contains("PERMISSION_DENIED"));
    let forwarded = seen[1].to_string();
    assert!(!forwarded.contains(SCOPED_DENIAL));
    assert!(!forwarded.contains(OUTSIDE_DENIAL));
    assert_eq!(
        fs::read_to_string(workspace.join("write.txt")).unwrap(),
        "written through the Device"
    );
    assert!(!workspace.join("other.txt").exists());
    assert!(!profile.exists());
    drop(seen);
    verify_image_size_limit(&engine, &token, &created["session_id"], &config, &workspace).await;
    engine.stop().await;
    let process = Command::new("/bin/ps")
        .args(["-p", &device.to_string(), "-o", "comm="])
        .output()
        .await
        .unwrap();
    assert!(
        !process.status.success()
            || !String::from_utf8_lossy(&process.stdout).contains("anywhere-device")
    );
}
