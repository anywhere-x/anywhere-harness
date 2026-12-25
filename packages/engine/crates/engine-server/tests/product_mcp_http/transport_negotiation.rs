use super::*;

// TL-33: the streamable initialize falling back to the legacy HTTP+SSE
// transport, and the failures that must NOT fall back.

// @scenario mcp-http-transport-negotiation@966ff2eba5fcd9e4
#[tokio::test]
async fn legacy_sse_endpoint_falls_back_and_completes_discovery() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    // One legacy server: GET /sse opens the event stream (relative endpoint
    // event), POST /messages receives JSON-RPC, replies ride the stream.
    let streams = Arc::new(Mutex::new(Vec::<tokio::sync::mpsc::UnboundedSender<String>>::new()));
    let mut fixture = tokio::task::JoinSet::new();
    fixture.spawn({
        let streams = streams.clone();
        async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else { return };
                let streams = streams.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| {
                                let streams = streams.clone();
                                async move {
                                    Ok::<_, Infallible>(
                                        legacy_reply(request, streams).await,
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        }
    });
    async fn legacy_reply(
        request: Request<Incoming>,
        streams: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<String>>>>,
    ) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
        let (parts, incoming) = request.into_parts();
        let path = parts.uri.path();
        let big = path == "/sse-big";
        if parts.method == hyper::Method::GET && (path == "/sse" || big) {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<String>();
            streams.lock().unwrap().push(sender);
            let first = format!(
                "event: endpoint\ndata: /messages?sessionId=f{}\n\nevent: open\n\n",
                u8::from(big)
            );
            let opened = futures_util::stream::once(async move {
                Ok::<_, Infallible>(Frame::data(first.into_bytes().into()))
            });
            let replies = futures_util::stream::unfold(receiver, |mut rx| async move {
                rx.recv().await.map(|message| {
                    (
                        Ok::<_, Infallible>(Frame::data(
                            format!("event: message\ndata: {message}\n\n")
                                .into_bytes()
                                .into(),
                        )),
                        rx,
                    )
                })
            });
            let stream = futures_util::StreamExt::chain(opened, replies);
            return Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(UnsyncBoxBody::new(StreamBody::new(stream)))
                .unwrap();
        }
        if parts.method == hyper::Method::POST && path == "/messages" {
            let body = incoming.collect().await.unwrap().to_bytes();
            let message: Value = serde_json::from_slice(&body).unwrap();
            let big = parts.uri.query().is_some_and(|q| q.contains("sessionId=f1"));
            let senders = streams.lock().unwrap();
            if let Some(sender) = senders.first() {
                if let Some(id) = message.get("id") {
                    // A proper JSON-RPC response: id + result, never method.
                    let reply = json!({"jsonrpc":"2.0","id":id,"result": match message["method"].as_str().unwrap() {
                        "initialize" => json!({"protocolVersion":"2024-11-05",
                            "capabilities":{"tools":{}},
                            "serverInfo":{"name":"legacy-fixture","version":"1"}}),
                        "tools/list" => {
                            let count = if big { 60 } else { 1 };
                            let tools: Vec<Value> = (0..count).map(|i| json!({
                                "name": format!("legacy_tool_{i}"),
                                "description": format!("工具 {i} 的较长中文描述，用于撑大响应体积，模拟真实工作台 MCP 的工具清单。"),
                                "inputSchema": {"type":"object","properties":{
                                    "input":{"type":"object","properties":{
                                        "projectId":{"type":"string"},
                                        "offset":{"type":"integer","format":"int32"},
                                        "limit":{"type":"integer","format":"int32"},
                                        "nested":{"type":"object","properties":{
                                            "deep":{"type":"object","properties":{
                                                "value":{"type":"string"},
                                                "flag":{"type":"boolean"}
                                            },"required":["value","flag"]}
                                        },"required":["deep"]}
                                    },"required":["projectId","offset","limit","nested"]}
                                },"required":["input"],"additionalProperties":false}
                            })).collect();
                            json!({"tools": tools})
                        },
                        other => panic!("unexpected fixture method {other}"),
                    }});
                    sender.send(reply.to_string()).unwrap();
                }
            }
            return response(StatusCode::ACCEPTED, "application/json", "").map(BodyExt::boxed_unsync);
        }
        if parts.method == hyper::Method::POST && path == "/sse" {
            // The streamable probe: a plain 404 with no body.
            return response(StatusCode::NOT_FOUND, "application/json", "").map(BodyExt::boxed_unsync);
        }
        if path == "/v1/responses" {
            // The fixture model: one completed turn, no tool calls.
            let body = event("response.output_text.delta", json!({"delta":"Ready"}))
                + &event("response.completed", json!({"response":{"status":"completed"}}));
            return response(StatusCode::OK, "text/event-stream", body).map(BodyExt::boxed_unsync);
        }
        response(StatusCode::NOT_FOUND, "application/json", "").map(BodyExt::boxed_unsync)
    }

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
    let registration = engine.post("/v1/products", None, json!({"name":"legacy fixture","product_id":PRODUCT})).await;
    let token = jwt(registration["private_key_pem"].as_str().unwrap());
    let created = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"legacy-sse"})).await;
    let session = created["session_id"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();

    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"discover",
        "input":{"kind":"message","text":"Discover legacy tools."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{origin}/v1"),"max_retries":0}],
            "permission":{"preset":"workspace_default"},
            "mcps":[{"name":"legacy","transport":"http","url":format!("{origin}/sse")}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"discover"}));
    let source = timeout(LIMIT, async {
        loop {
            let sources: Vec<Value> = journal(&db, session).into_iter()
                .filter(|row| row.kind == "tools.resolved")
                .flat_map(|row| row.data["sources"].as_array().cloned().unwrap_or_default())
                .filter(|source| source["name"] == "legacy")
                .collect();
            if let Some(source) = sources.into_iter().next() {
                break source;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("discovery reached a durable result");
    assert_eq!(source["status"], "ok", "legacy fallback completed discovery: {source}");
    timeout(LIMIT, async {
        loop {
            let ended = journal(&db, session).into_iter()
                .any(|row| row.kind == "run.ended");
            if ended {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the run reached a durable terminal result");
    let agent = {
        let (terminal, _) = engine.observe(&token, session).await;
        terminal["agents"][0].clone()
    };
    assert_eq!(agent["last_outcome"], "completed");
    assert_eq!(agent["tool_sources"][0]["status"], "ok");
    engine.stop().await;
}

// @scenario mcp-http-transport-negotiation@966ff2eba5fcd9e4
#[tokio::test]
async fn legacy_sse_large_catalogue_parses_lf_separated_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    // One legacy server: GET /sse opens the event stream (relative endpoint
    // event), POST /messages receives JSON-RPC, replies ride the stream.
    let streams = Arc::new(Mutex::new(Vec::<tokio::sync::mpsc::UnboundedSender<String>>::new()));
    let mut fixture = tokio::task::JoinSet::new();
    fixture.spawn({
        let streams = streams.clone();
        async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else { return };
                let streams = streams.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| {
                                let streams = streams.clone();
                                async move {
                                    Ok::<_, Infallible>(
                                        legacy_reply(request, streams).await,
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        }
    });
    async fn legacy_reply(
        request: Request<Incoming>,
        streams: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<String>>>>,
    ) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
        let (parts, incoming) = request.into_parts();
        let path = parts.uri.path();
        let big = path == "/sse-big";
        if parts.method == hyper::Method::GET && (path == "/sse" || big) {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<String>();
            streams.lock().unwrap().push(sender);
            let first = format!(
                "event: endpoint\ndata: /messages?sessionId=f{}\n\nevent: open\n\n",
                u8::from(big)
            );
            let opened = futures_util::stream::once(async move {
                Ok::<_, Infallible>(Frame::data(first.into_bytes().into()))
            });
            let replies = futures_util::stream::unfold(receiver, |mut rx| async move {
                rx.recv().await.map(|message| {
                    (
                        Ok::<_, Infallible>(Frame::data(
                            format!("event: message\ndata: {message}\n\n")
                                .into_bytes()
                                .into(),
                        )),
                        rx,
                    )
                })
            });
            let stream = futures_util::StreamExt::chain(opened, replies);
            return Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(UnsyncBoxBody::new(StreamBody::new(stream)))
                .unwrap();
        }
        if parts.method == hyper::Method::POST && path == "/messages" {
            let body = incoming.collect().await.unwrap().to_bytes();
            let message: Value = serde_json::from_slice(&body).unwrap();
            let big = parts.uri.query().is_some_and(|q| q.contains("sessionId=f1"));
            let senders = streams.lock().unwrap();
            if let Some(sender) = senders.first() {
                if let Some(id) = message.get("id") {
                    // A proper JSON-RPC response: id + result, never method.
                    let reply = json!({"jsonrpc":"2.0","id":id,"result": match message["method"].as_str().unwrap() {
                        "initialize" => json!({"protocolVersion":"2024-11-05",
                            "capabilities":{"tools":{}},
                            "serverInfo":{"name":"legacy-fixture","version":"1"}}),
                        "tools/list" => {
                            let count = if big { 60 } else { 1 };
                            let tools: Vec<Value> = (0..count).map(|i| json!({
                                "name": format!("legacy_tool_{i}"),
                                "description": format!("工具 {i} 的较长中文描述，用于撑大响应体积，模拟真实工作台 MCP 的工具清单。"),
                                "inputSchema": {"type":"object","properties":{
                                    "input":{"type":"object","properties":{
                                        "projectId":{"type":"string"},
                                        "offset":{"type":"integer","format":"int32"},
                                        "limit":{"type":"integer","format":"int32"},
                                        "nested":{"type":"object","properties":{
                                            "deep":{"type":"object","properties":{
                                                "value":{"type":"string"},
                                                "flag":{"type":"boolean"}
                                            },"required":["value","flag"]}
                                        },"required":["deep"]}
                                    },"required":["projectId","offset","limit","nested"]}
                                },"required":["input"],"additionalProperties":false}
                            })).collect();
                            json!({"tools": tools})
                        },
                        other => panic!("unexpected fixture method {other}"),
                    }});
                    sender.send(reply.to_string()).unwrap();
                }
            }
            return response(StatusCode::ACCEPTED, "application/json", "").map(BodyExt::boxed_unsync);
        }
        if parts.method == hyper::Method::POST && path == "/sse" {
            // The streamable probe: a plain 404 with no body.
            return response(StatusCode::NOT_FOUND, "application/json", "").map(BodyExt::boxed_unsync);
        }
        if path == "/v1/responses" {
            // The fixture model: one completed turn, no tool calls.
            let body = event("response.output_text.delta", json!({"delta":"Ready"}))
                + &event("response.completed", json!({"response":{"status":"completed"}}));
            return response(StatusCode::OK, "text/event-stream", body).map(BodyExt::boxed_unsync);
        }
        response(StatusCode::NOT_FOUND, "application/json", "").map(BodyExt::boxed_unsync)
    }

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
    let registration = engine.post("/v1/products", None, json!({"name":"legacy fixture","product_id":PRODUCT})).await;
    let token = jwt(registration["private_key_pem"].as_str().unwrap());
    let created = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"legacy-sse"})).await;
    let session = created["session_id"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();

    let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
        "session_id":session,"request_id":"discover",
        "input":{"kind":"message","text":"Discover legacy tools."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{origin}/v1"),"max_retries":0}],
            "permission":{"preset":"workspace_default"},
            "mcps":[{"name":"legacy","transport":"http","url":format!("{origin}/sse-big")}],
        },
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"discover"}));
    let source = timeout(LIMIT, async {
        loop {
            let sources: Vec<Value> = journal(&db, session).into_iter()
                .filter(|row| row.kind == "tools.resolved")
                .flat_map(|row| row.data["sources"].as_array().cloned().unwrap_or_default())
                .filter(|source| source["name"] == "legacy")
                .collect();
            if let Some(source) = sources.into_iter().next() {
                break source;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("discovery reached a durable result");
    assert_eq!(source["status"], "ok", "large legacy catalogue discovery: {source}");
    assert_eq!(source["tools"].as_array().map(|a| a.len()), Some(60), "all 60 tools discovered");
    engine.stop().await;
}

// @scenario mcp-http-transport-negotiation@966ff2eba5fcd9e4
#[tokio::test]
async fn streamable_auth_and_server_errors_do_not_fall_back() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let mut fixture = tokio::task::JoinSet::new();
    fixture.spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else { return };
            tokio::spawn(async move {
                let _ = http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(socket),
                        service_fn(|request: Request<Incoming>| async move {
                            let path = request.uri().path().to_owned();
                            let status = match path.as_str() {
                                "/unauthorized" => StatusCode::UNAUTHORIZED,
                                "/server_error" => StatusCode::INTERNAL_SERVER_ERROR,
                                _ => StatusCode::OK,
                            };
                            Ok::<_, Infallible>(response(status, "application/json", ""))
                        }),
                    )
                    .await;
            });
        }
    });  // fixture: accept loop runs until the engine process exits
    let _ = &fixture;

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
    let registration = engine.post("/v1/products", None, json!({"name":"no fallback","product_id":PRODUCT})).await;
    let token = jwt(registration["private_key_pem"].as_str().unwrap());
    let created = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"no-fallback"})).await;
    let session = created["session_id"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();

    // The engine maps a plain HTTP 401 from an MCP endpoint to
    // mcp_unreachable (there is no OAuth flow here); the point of this test
    // is that neither case triggers a legacy fallback attempt.
    for (name, path, expected) in [
        ("unauthorized", "/unauthorized", "mcp_unreachable"),
        ("server_error", "/server_error", "mcp_unreachable"),
    ] {
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":name,
            "input":{"kind":"message","text":format!("Probe {name}.")},
            "config":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("{origin}/v1"),"max_retries":0}],
                "permission":{"preset":"workspace_default"},
                "mcps":[{"name":name,"transport":"http","url":format!("{origin}{path}")}],
            },
        })).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":name}));
        let source = timeout(LIMIT, async {
            loop {
                let sources: Vec<Value> = journal(&db, session).into_iter()
                    .filter(|row| row.kind == "tools.resolved")
                    .flat_map(|row| row.data["sources"].as_array().cloned().unwrap_or_default())
                    .filter(|source| source["name"] == name)
                    .collect();
                if let Some(source) = sources.into_iter().next() {
                    break source;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("discovery reached a durable result");
        assert_eq!(source["status"], "failed", "{name}: {source}");
        assert_eq!(source["reason"], expected, "{name}: {source}");
    }
    engine.stop().await;
}
