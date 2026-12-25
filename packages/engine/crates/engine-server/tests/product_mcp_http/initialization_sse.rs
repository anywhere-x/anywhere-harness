use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

struct Gate {
    arrived: Semaphore,
    release: Semaphore,
}

impl Gate {
    fn new() -> Self {
        Self { arrived: Semaphore::new(0), release: Semaphore::new(0) }
    }

    async fn entered(&self) {
        timeout(LIMIT, self.arrived.acquire())
            .await
            .expect("MCP source reached its tools/list barrier")
            .unwrap()
            .forget();
    }
}

async fn fixture_reply(
    request: Request<Incoming>,
    gates: Arc<[Gate; 2]>,
    deadline_notice_seen: Arc<AtomicBool>,
) -> Response<Full<Bytes>> {
    let (parts, incoming) = request.into_parts();
    if parts.uri.path() == "/v1/responses" {
        return response(
            StatusCode::OK,
            "text/event-stream",
            event("response.output_text.delta", json!({"delta":"Ready"}))
                + &event("response.completed", json!({"response":{"status":"completed"}})),
        );
    }
    let path = parts.uri.path();
    let body: Value = serde_json::from_slice(&incoming.collect().await.unwrap().to_bytes()).unwrap();
    let method = body["method"].as_str().unwrap();
    if path == "/deadline" && matches!(method, "initialize" | "notifications/initialized") {
        if method == "notifications/initialized" {
            deadline_notice_seen.store(true, Ordering::Relaxed);
        }
        // Exercise elapsed handshake time: each response fits into the budget,
        // but waiting for both responses takes longer than the budget.
        sleep(Duration::from_millis(750)).await;
    }
    let result = match method {
        "initialize" => json!({"protocolVersion":VERSION,"capabilities":{"tools":{}},
            "serverInfo":{"name":"gated-fixture","version":"1"}}),
        "notifications/initialized" | "notifications/cancelled" => {
            return response(StatusCode::ACCEPTED, "application/json", "");
        }
        "tools/list" => {
            let gate = match path {
                "/ok" => Some(&gates[0]),
                "/bad" => Some(&gates[1]),
                "/deadline" => None,
                _ => panic!("unexpected fixture path: {path}"),
            };
            if let Some(gate) = gate {
                gate.arrived.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            if path == "/bad" {
                return response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "");
            }
            json!({"tools":[{"name":TOOL,"inputSchema":schema()}]})
        }
        method => panic!("unexpected fixture method: {method}"),
    };
    response(
        StatusCode::OK,
        "application/json",
        json!({"jsonrpc":"2.0","id":body["id"],"result":result}).to_string(),
    )
}

async fn opening_previews(stream: &mut reqwest::Response, buffer: &mut Vec<u8>) -> Vec<Value> {
    let (event, frame) = timeout(LIMIT, read_frame(stream, buffer)).await.unwrap();
    assert_eq!(event, "live_snapshot");
    frame["items"].as_array().unwrap().clone()
}

#[derive(Default)]
struct LiveState {
    items: std::collections::HashMap<String, Value>,
    warning: Option<Value>,
}

async fn wait_live(
    stream: &mut reqwest::Response,
    buffer: &mut Vec<u8>,
    state: &mut LiveState,
    expected: &str,
    predicate: impl Fn(&LiveState) -> bool,
) {
    let result = timeout(LIMIT, async {
        while !predicate(state) {
            let (event, frame) = read_frame(stream, buffer).await;
            match event.as_str() {
                "live" => {
                    let item = &frame["op"]["put"]["item"];
                    state.items.insert(item["item_id"].as_str().unwrap().to_owned(), item.clone());
                }
                "live_remove" => {
                    for id in frame["item_ids"].as_array().unwrap() {
                        state.items.remove(id.as_str().unwrap());
                    }
                }
                "update" => {
                    if let Some(items) = frame["upsert_items"].as_array() {
                        for item in items.iter().filter(|item| item["kind"] == "tools.resolved") {
                            assert!(state.warning.replace(item.clone()).is_none(), "one warning for the batch");
                        }
                    }
                },
                other => panic!("unexpected observation event {other}: {frame}"),
            }
        }
    }).await;
    assert!(result.is_ok(), "waiting for {expected}, keys {:?}", state.items.keys().collect::<Vec<_>>());
}

// @scenario mcp-initialization-sse@a47ae586589d7ab8
#[tokio::test]
async fn mcp_initialization_is_live_before_catalogues_return() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let gates = Arc::new([Gate::new(), Gate::new()]);
    let deadline_notice_seen = Arc::new(AtomicBool::new(false));
    let mut fixture = tokio::task::JoinSet::new();
    fixture.spawn({
        let gates = gates.clone();
        let deadline_notice_seen = deadline_notice_seen.clone();
        async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let (socket, _) = result.unwrap();
                        let gates = gates.clone();
                        let deadline_notice_seen = deadline_notice_seen.clone();
                        connections.spawn(async move {
                            let server = http1::Builder::new().serve_connection(
                                TokioIo::new(socket), service_fn(move |request| {
                                    let gates = gates.clone();
                                    let deadline_notice_seen = deadline_notice_seen.clone();
                                    async move { Ok::<_, Infallible>(fixture_reply(request, gates, deadline_notice_seen).await) }
                                }),
                            );
                            let _ = server.await;
                        });
                    }
                    Some(result) = connections.join_next() => result.unwrap(),
                }
            }
        }
    });
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("engine.db");
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    fs::write(directory.path().join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(directory.path(), &master).await;
    let registration = engine.post("/v1/products", None, json!({"name":"MCP SSE fixture","product_id":PRODUCT})).await;
    let token = jwt(registration["private_key_pem"].as_str().unwrap());
    let created = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"mcp-sse"})).await;
    let session = created["session_id"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();

    for stop in [false, true] {
        let mcps = if stop {
            json!([{"name":"stopped","transport":"http","url":format!("{origin}/ok")}])
        } else {
            json!([{"name":"first","transport":"http","url":format!("{origin}/ok")},
                {"name":"second","transport":"http","url":format!("{origin}/bad")}])
        };
        let (_, mut stream) = engine.observe(&token, session).await;
        let mut buffer = Vec::new();
        assert!(opening_previews(&mut stream, &mut buffer).await.is_empty());
        let request_id = if stop { "stop" } else { "discover" };
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":request_id,
            "input":{"kind":"message","text":"Discover fixture tools."},
            "config":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("{origin}/v1"),"max_retries":0}],
                "permission":{"preset":"workspace_default"},
                "mcps":mcps,
            },
        })).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":request_id}));
        gates[0].entered().await;
        if !stop { gates[1].entered().await; }
        let mut state = LiveState::default();
        let names: &[&str] = if stop { &["stopped"] } else { &["first", "second"] };
        let mut markers = std::collections::HashMap::new();
        let mut run_id = String::new();
        for &name in names {
            let matches = |item: &Value| item["kind"] == "mcp_prepare" && item["name"] == name;
            wait_live(&mut stream, &mut buffer, &mut state, &format!("mcp_prepare for {name}"),
                |state| state.items.values().any(matches)).await;
            let item = state.items.values().find(|item| matches(item)).unwrap();
            let marker_run = item["run_id"].as_str().unwrap();
            if run_id.is_empty() { run_id = marker_run.to_owned(); }
            assert_eq!(marker_run, run_id);
            let key = item["item_id"].as_str().unwrap();
            assert_eq!(key, format!("live:{run_id}:mcp:{name}"));
            markers.insert(name, key.to_owned());
        }
        assert!(!journal(&db, session).iter().any(|row| row.run == run_id && row.kind == "tools.resolved"));
        if stop {
            let stopped = engine.post("/sessions/stop", Some(&token), json!({"session_id":session,"run_id":run_id})).await;
            assert_eq!(stopped, json!({"status":"accepted","run_id":run_id}));
            wait_live(&mut stream, &mut buffer, &mut state, "remove for stopped after user stop",
                |state| !state.items.contains_key(&markers["stopped"])).await;
            gates[0].release.add_permits(1);
        } else {
            gates[0].release.add_permits(1);
            wait_live(&mut stream, &mut buffer, &mut state, "remove for first after success",
                |state| !state.items.contains_key(&markers["first"])).await;
            assert!(state.items.contains_key(&markers["second"]));
            gates[1].release.add_permits(1);
            wait_live(&mut stream, &mut buffer, &mut state, "remove for second after failure",
                |state| !state.items.contains_key(&markers["second"])).await;
        }
        let rows = timeout(LIMIT, async {
            loop {
                let rows: Vec<_> = journal(&db, session).into_iter().filter(|row| row.run == run_id).collect();
                if rows.iter().any(|row| row.kind == "run.ended") { break rows; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("MCP fixture reached a durable terminal result");
        let (terminal, mut reopened) = engine.observe(&token, session).await;
        let agent = &terminal["agents"][0];
        assert_eq!(agent["last_outcome"], if stop { "interrupted" } else { "completed" });
        assert!(opening_previews(&mut reopened, &mut Vec::new()).await.iter().all(|item| item["kind"] != "mcp_prepare"));
        if stop {
            assert!(!rows.iter().any(|row| row.kind == "tools.resolved"));
        } else {
            assert_eq!(agent["tool_sources"][0]["status"], "ok");
            assert_eq!(agent["tool_sources"][1]["status"], "failed");
            assert_eq!(once(&rows, "tools.resolved").data["sources"][0]["name"], "first");
            assert_eq!(once(&rows, "tools.resolved").data["sources"][1]["name"], "second");
            wait_live(&mut stream, &mut buffer, &mut state, "committed MCP warning",
                |state| state.warning.is_some()).await;
            let warning = state.warning.as_ref().unwrap();
            let failed = &once(&rows, "tools.resolved").data["sources"][1];
            assert_eq!(warning["run_id"], run_id);
            assert_eq!(warning["failed_sources"], json!([{"name":"second","reason":failed["reason"]}]));
            for request in [json!({"session_id":session}), json!({"session_id":session,"run_id":run_id})] {
                let timeline = engine.post("/sessions/timeline/read", Some(&token), request).await;
                let warnings: Vec<_> = timeline["items"].as_array().unwrap().iter()
                    .filter(|item| item["kind"] == "tools.resolved" && item["run_id"] == run_id).collect();
                assert_eq!(warnings, vec![warning]);
            }
        }
    }
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"handshake-budget",
        "input":{"kind":"message","text":"Apply the configured handshake deadline."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{origin}/v1"),"max_retries":0}],
            "permission":{"preset":"workspace_default"},
            "mcps":[{"name":"deadline","transport":"http","url":format!("{origin}/deadline"),
                "timeouts":{"initialize_s":1.2}}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"handshake-budget"}));
    let source = timeout(LIMIT, async {
        loop {
            if let Some(source) = journal(&db, session).into_iter()
                .filter(|row| row.kind == "tools.resolved")
                .find_map(|row| {
                    let source = &row.data["sources"][0];
                    (source["name"] == "deadline").then(|| source.clone())
                })
            {
                break source;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the engine committed the result of tool discovery");
    assert!(deadline_notice_seen.load(Ordering::Relaxed),
        "the initialize response arrived and the client sent the second handshake request");
    assert_eq!(source["status"], "failed");
    assert_eq!(source["reason"], "mcp_timeout");
    engine.stop().await;
}
