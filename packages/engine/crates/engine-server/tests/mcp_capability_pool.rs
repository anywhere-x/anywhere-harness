//! Capability-driven MCP catalogue and shared-connection Run discovery contexts
//! through a fresh Engine process and a scripted Streamable HTTP MCP peer.
//! @proves TL-07 TL-11 TL-12 TL-22 TL-23 TS-05 TS-06
// @scenario mcp-capability-declarations@cc24b8085ceb19e9
// @scenario mcp-pool-discovery-context@a8cd385e30ff0870

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    convert::Infallible,
    fs,
    process::Stdio,
    sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}},
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use sha2::Sha256;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};

const BUDGET: Duration = Duration::from_secs(30);
const PRODUCT: &str = "fixture-mcp-capability";
const MAIN: &str = "m";
const ALPHA: &str = "alpha";
const BETA: &str = "beta";
const GAMMA: &str = "gamma";
const VERSION: &str = "2025-06-18";
const FIRST: &str = "file:///first";
const LATER: &str = "file:///registered-later";

// ---------------------------------------------------------------- MCP fixture

#[derive(Default)]
struct Observed {
    /// JSON-RPC request methods in arrival order (`notifications/*` included).
    methods: Vec<String>,
    /// `_meta` bodies of every `tools/call` request.
    calls: Vec<Value>,
}

struct McpFixture {
    origin: String,
    observed: Arc<Mutex<Observed>>,
    /// Handshake counter, shared by every connection this fixture served.
    handshakes: Arc<AtomicUsize>,
    /// `resources/list` call counter; the catalogue only ever grows.
    listings: Arc<AtomicUsize>,
    _server: JoinSet<()>,
}

impl McpFixture {
    /// `flip_after` redeclares the server from resources to prompts once a
    /// fresh process reconnects (a new pool must re-handshake).
    async fn start(flip_after: usize) -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", socket.local_addr().unwrap());
        let observed = Arc::new(Mutex::new(Observed::default()));
        let handshakes = Arc::new(AtomicUsize::new(0));
        let listings = Arc::new(AtomicUsize::new(0));
        let mut server = JoinSet::new();
        let (serve_observed, serve_handshakes, serve_listings) =
            (Arc::clone(&observed), Arc::clone(&handshakes), Arc::clone(&listings));
        server.spawn(async move {
            loop {
                let Ok((stream, _)) = socket.accept().await else {
                    break;
                };
                let observed = Arc::clone(&serve_observed);
                let handshakes = Arc::clone(&serve_handshakes);
                let listings = Arc::clone(&serve_listings);
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(move |request| {
                                reply(
                                    request,
                                    Arc::clone(&observed),
                                    Arc::clone(&handshakes),
                                    Arc::clone(&listings),
                                    flip_after,
                                )
                            }),
                        )
                        .await;
                });
            }
        });
        Self {
            origin,
            observed,
            handshakes,
            listings,
            _server: server,
        }
    }

    fn methods(&self) -> Vec<String> {
        self.observed.lock().unwrap().methods.clone()
    }

    fn handshakes(&self) -> usize {
        self.handshakes.load(Ordering::SeqCst)
    }

    fn calls(&self) -> Vec<Value> {
        self.observed.lock().unwrap().calls.clone()
    }

}

async fn reply(
    request: Request<Incoming>,
    observed: Arc<Mutex<Observed>>,
    handshakes: Arc<AtomicUsize>,
    listings: Arc<AtomicUsize>,
    flip_after: usize,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Infallible> {
    let (parts, incoming) = request.into_parts();
    let mode = parts.uri.query().unwrap_or_default().to_owned();
    let body: Value = serde_json::from_slice(&incoming.collect().await.unwrap().to_bytes())
        .unwrap_or(Value::Null);
    let method = body["method"].as_str().unwrap_or_default().to_owned();
    {
        let mut seen = observed.lock().unwrap();
        seen.methods.push(method.clone());
        if method == "tools/call" {
            seen.calls.push(body["params"]["_meta"].clone());
        }
    }
    let ok = |result: Value| {
        response(
            StatusCode::OK,
            "application/json",
            json!({"jsonrpc":"2.0","id":body["id"],"result":result}).to_string(),
        )
    };
    match method.as_str() {
        "initialize" => {
            let count = handshakes.fetch_add(1, Ordering::SeqCst) + 1;
            let capabilities = if mode.contains("caps=none") {
                json!({})
            } else if mode.contains("badtop") {
                json!([])
            } else if mode.contains("toolnotobject") {
                json!({"tools": false, "resources": {}, "prompts": {}})
            } else if mode.contains("caps=flip") {
                if count > flip_after {
                    json!({"prompts": {}})
                } else {
                    json!({"resources": {}})
                }
            } else if mode.contains("caps=resources") {
                json!({"resources": {}})
            } else if mode.contains("caps=prompts") {
                json!({"prompts": {}})
            } else {
                json!({"tools": {}, "resources": {}, "prompts": {}})
            };
            Ok(ok(json!({
                "protocolVersion":VERSION,"capabilities":capabilities,
                "serverInfo":{"name":"fixture","version":"1"},
            })))
        }
        "notifications/initialized" => {
            Ok(response(StatusCode::ACCEPTED, "application/json", ""))
        }
        "notifications/cancelled" => {
            Ok(response(StatusCode::ACCEPTED, "application/json", ""))
        }
        "tools/list" if mode == "paged-deadline" => {
            // Both pages fit on their own. Their combined latency exceeds the budget.
            sleep(Duration::from_millis(750)).await;
            let page = if body["params"]["cursor"].is_null() {
                json!({"tools":[],"nextCursor":"second"})
            } else {
                assert_eq!(body["params"]["cursor"], "second");
                json!({"tools":[{"name":"ping","inputSchema":{"type":"object"}}]})
            };
            Ok(ok(page))
        }
        "tools/list" => Ok(ok(json!({"tools":[{
            "name":"ping","title":"Pong","description":"answer pings",
            "inputSchema":{"type":"object","properties":{}},
            "annotations":{"readOnlyHint":true},
        }],"_meta":{"protocol":"anywhere-v2"}}))),
        "resources/list" => {
            let call = listings.fetch_add(1, Ordering::SeqCst) + 1;
            let mut uris = vec![FIRST];
            if call > 1 {
                uris.push(LATER);
            }
            let items: Vec<_> = uris
                .iter()
                .map(|uri| json!({"uri":uri,"name":uri.rsplit('/').next().unwrap()}))
                .collect();
            Ok(ok(json!({"resources":items})))
        }
        "prompts/list" => Ok(ok(json!({"prompts":[{
            "name":"review","description":"review by topic",
            "arguments":[{"name":"topic","description":"the topic","required":true}],
        }]}))),
        "tools/call" if mode == "progress-deadline" => {
            let progress = json!({"jsonrpc":"2.0","method":"notifications/progress",
                "params":{"progressToken":"fixture","progress":1}});
            let complete = json!({"jsonrpc":"2.0","id":body["id"],
                "result":{"content":[{"type":"text","text":"pong"}]}});
            let frames = futures_util::stream::iter([progress, complete])
                .then(|message| async move {
                    sleep(Duration::from_millis(750)).await;
                    Ok(Frame::data(Bytes::from(format!("data: {message}\n\n"))))
                });
            Ok(Response::builder()
                .header("content-type", "text/event-stream")
                .body(StreamBody::new(frames).boxed_unsync())
                .unwrap())
        }
        "tools/call" => {
            if body["params"]["arguments"]["hold"] == "true" {
                return Ok(ok(json!({"content":[],"_meta":{"outcome":"suspended",
                    "block":{"kind":"fixture_gate","payload":{"code":"held"}}}})));
            }
            Ok(ok(json!({"content":[{"type":"text","text":"pong"}]})))
        }
        "resources/read" => {
            let uri = body["params"]["uri"].as_str().unwrap_or_default();
            Ok(ok(json!({"contents":[
                {"uri":uri,"mimeType":"text/plain","text":"fixture resource body"}]})))
        }
        "prompts/get" => Ok(ok(json!({"messages":[{"role":"user","content":{
            "type":"text","text":"review points: fixture"}}]}))),
        other => panic!("unexpected fixture RPC method {other}"),
    }
}

fn response(status: StatusCode, mime: &str, body: impl Into<Bytes>) -> Response<UnsyncBoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(status)
        .header("content-type", mime)
        .body(Full::new(body.into()).boxed_unsync())
        .unwrap()
}

// ------------------------------------------------------------ model fixture

struct Responses {
    url: String,
    turns: mpsc::Receiver<Turn>,
    _server: JoinSet<()>,
}

struct Turn {
    request: Value,
    reply: mpsc::Sender<String>,
}

impl Responses {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (sender, turns) = mpsc::channel(8);
        let mut server = JoinSet::new();
        server.spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let sender = sender.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| capture(request, sender.clone())),
                        )
                        .await;
                });
            }
        });
        Self {
            url,
            turns,
            _server: server,
        }
    }

    fn model(&self, id: &str, name: &str) -> Value {
        json!({"id":id,"provider":"openai-responses","name":name,"base_url":self.url,
               "timeout_s":60,"max_retries":0})
    }

    async fn next(&mut self) -> Turn {
        timeout(BUDGET, self.turns.recv())
            .await
            .expect("Responses request")
            .expect("live mock")
    }
}

async fn capture(
    request: Request<Incoming>,
    sender: mpsc::Sender<Turn>,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Infallible> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let (reply, events) = mpsc::channel(4);
    sender
        .send(Turn {
            request: serde_json::from_slice(&body).unwrap(),
            reply,
        })
        .await
        .unwrap();
    let events = futures_util::stream::unfold(events, |mut events| async move {
        let data = events.recv().await?;
        Some((Ok(Frame::data(Bytes::from(data))), events))
    });
    Ok(Response::builder()
        .header("content-type", "text/event-stream")
        .body(StreamBody::new(events).boxed_unsync())
        .unwrap())
}

impl Turn {
    fn tool(self, call: &str, name: &str, args: &Value) {
        self.respond(event(
            "response.output_item.done",
            json!({"output_index":0,"item":{
                "type":"function_call","call_id":call,"name":name,"arguments":args.to_string(),
            }}),
        ));
    }

    fn finish(self, text: &str) {
        self.respond(event("response.output_text.delta", json!({"delta":text})));
    }

    fn respond(self, mut data: String) {
        data.push_str(&event(
            "response.completed",
            json!({"response":{"status":"completed"}}),
        ));
        self.reply.try_send(data).unwrap();
    }
}

fn event(kind: &str, mut payload: Value) -> String {
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}

fn declared_tools(request: &Value) -> Vec<String> {
    // The model sees the wire spelling of each catalogue name (`src.name`).
    let mut names: Vec<String> = request["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .filter(|name| {
                    [ALPHA, BETA, GAMMA]
                        .iter()
                        .any(|source| name.starts_with(&format!("{source}__")))
                })
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn declaration<'a>(request: &'a Value, name: &str) -> &'a Value {
    request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == name)
        .unwrap_or_else(|| panic!("missing declaration {name}"))
}

// ----------------------------------------------------------- engine process

struct Engine {
    process: Child,
    db: Connection,
    dir: TempDir,
    client: Client,
    url: String,
    token: String,
    transport_key: String,
}

impl Engine {
    fn deployment(dir: &std::path::Path, max_active_runs: usize) -> Value {
        json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                      "max_active_runs":max_active_runs},
            "components":{"store":{"type":"sqlite","config":{"path":dir.join("capability.db")}},
                          "message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        })
    }

    async fn start() -> Self {
        Self::start_with_capacity(128).await
    }

    async fn start_with_capacity(max_active_runs: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("engine.json"),
            Self::deployment(dir.path(), max_active_runs).to_string(),
        )
        .unwrap();
        Self::launch(dir, None).await
    }

    async fn launch(dir: TempDir, prior: Option<(String, String)>) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment())
            .current_dir(dir.path())
            .arg("--config")
            .arg(dir.path().join("engine.json"))
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let mut announced = String::new();
        timeout(
            BUDGET,
            BufReader::new(process.stdout.take().unwrap()).read_line(&mut announced),
        )
        .await
        .unwrap()
        .unwrap();
        let url = announced
            .trim_end()
            .strip_prefix("Engine started: ")
            .expect("Engine listener")
            .to_owned();
        let client = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
        let (token, transport_key) = match prior {
            Some(prior) => prior,
            None => register(&client, &url).await,
        };
        let database = dir.path().join("capability.db");
        let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        Self {
            process,
            db,
            dir,
            client,
            url,
            token,
            transport_key,
        }
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        assert!(status.is_success(), "{path}: {status} {}", body["error"]);
        body
    }

    fn journal(&self, session: &str, agent: &str) -> Vec<(i64, String, Value)> {
        self.db
            .prepare_cached(
                "SELECT seq, type, content, run_id FROM journal WHERE session_id=?1 AND agent_id=?2 ORDER BY seq",
            )
            .unwrap()
            .query_map([session, agent], |row| {
                let content: String = row.get(2)?;
                let run_id: Option<String> = row.get(3)?;
                let mut fields: Value = serde_json::from_str(&content).unwrap();
                if let Some(run_id) = run_id {
                    fields["run_id"] = json!(run_id);
                }
                Ok((row.get(0)?, row.get(1)?, fields))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// All `tools.resolved` source rows of the agent, flattened across batches.
    fn sources(&self, session: &str, agent: &str) -> Vec<Value> {
        self.journal(session, agent)
            .into_iter()
            .filter(|(_, kind, _)| kind == "tools.resolved")
            .flat_map(|(_, _, row)| row["sources"].as_array().cloned().unwrap_or_default())
            .collect()
    }

    fn resolved_batches(&self, session: &str, agent: &str) -> Vec<Vec<Value>> {
        self.journal(session, agent)
            .into_iter()
            .filter(|(_, kind, _)| kind == "tools.resolved")
            .map(|(_, _, row)| row["sources"].as_array().cloned().unwrap_or_default())
            .collect()
    }

    async fn restart(mut self) -> Self {
        self.process.start_kill().unwrap();
        timeout(BUDGET, self.process.wait()).await.unwrap().unwrap();
        drop(self.db);
        let dir = self.dir;
        let prior = (self.token.clone(), self.transport_key.clone());
        Self::launch(dir, Some(prior)).await
    }

    async fn stop(mut self) {
        self.process
            .stdin
            .take()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(timeout(BUDGET, self.process.wait()).await.unwrap().unwrap().success());
    }
}

async fn register(client: &Client, url: &str) -> (String, String) {
    let registered: Value = client
        .post(format!("{url}/v1/products"))
        .json(&json!({"name":"MCP capability fixture","product_id":PRODUCT}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let key = RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap()).unwrap();
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
            "product_auth_version":"1","product_key_version":"1"
        })
        .to_string(),
    );
    let public = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(key).sign(public.as_bytes());
    let token = format!("{public}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()));
    let transport_key = registered["transport_public_key_pem"].as_str().unwrap().to_owned();
    (token, transport_key)
}

fn mcp_source(name: &str, url: &str) -> Value {
    json!({"name":name,"transport":"http","url":url})
}

// ------------------------------------------------------------------- tests

async fn submit_mcp_deadline_case(
    engine: &Engine,
    model: &Responses,
    fixture: &McpFixture,
    mode: &str,
    timeouts: Value,
) -> String {
    let created = engine
        .post("/sessions/create", json!({"request_id":mode}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    let admission = engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":mode,
        "input":{"kind":"message","text":"Discover or call fixture tools."},
        "config":{"agent":{"model_policy":{"model_id":"fixture"}},
                  "models":[model.model("fixture", "fixture")],
                  "permission":{"preset":"full_auto"},
                  "mcps":[{"name":ALPHA,"transport":"http",
                           "url":format!("{}/mcp?{mode}", fixture.origin), "timeouts":timeouts}]},
    })).await;
    assert_eq!(admission, json!({"request_id":mode,"status":"accepted"}));
    session
}

#[tokio::test]
async fn direct_tools_list_shares_one_deadline_across_pages() {
    let fixture = McpFixture::start(0).await;
    let mut model = Responses::start().await;
    let engine = Engine::start().await;
    let session = submit_mcp_deadline_case(
        &engine, &model, &fixture, "paged-deadline", json!({"list_tools_s":1.2}),
    ).await;
    let turn = model.next().await;
    let source = &engine.sources(&session, MAIN)[0];
    assert_eq!(fixture.methods().iter().filter(|method| *method == "tools/list").count(), 2);
    assert_eq!(source["status"], "failed");
    assert_eq!(source["reason"], "mcp_timeout");
    assert!(declared_tools(&turn.request).is_empty());
    turn.finish("discovery settled");
    engine.stop().await;
}

#[tokio::test]
async fn direct_tool_call_deadline_covers_progress_through_final_response() {
    let fixture = McpFixture::start(0).await;
    let mut model = Responses::start().await;
    let engine = Engine::start().await;
    let session = submit_mcp_deadline_case(
        &engine, &model, &fixture, "progress-deadline", json!({"call_tool_s":1.2}),
    ).await;
    model.next().await.tool("deadline-call", "alpha__ping", &json!({}));
    let turn = model.next().await;
    let rows = engine.journal(&session, MAIN);
    let (_, _, terminal) = rows.iter().find(|(_, kind, _)| kind == "tool.ended").unwrap();
    assert_eq!(terminal["outcome"], "failed");
    assert_eq!(terminal["message"]["content"], "mcp_timeout");
    assert_eq!(fixture.calls().len(), 1);
    turn.finish("tool settled");
    engine.stop().await;
}

// @scenario engine-no-resource-catalog@c13c2b66c1a1deae
#[tokio::test]
async fn resource_catalog_is_absent_and_mcp_discovery_waits_for_execution() {
    let fixture = McpFixture::start(0).await;
    let mut model = Responses::start().await;
    let engine = Engine::start_with_capacity(1).await;
    timeout(BUDGET, async {
        loop {
            let ready = engine.client.get(format!("{}/readyz", engine.url)).send().await.unwrap();
            if ready.status() == StatusCode::OK {
                break;
            }
            assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
            sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("isolated engine readiness");
    assert!(fixture.methods().is_empty());

    // Reserve the only execution slot through a model exchange, then admit a
    // second session whose MCP source can be reached only at runtime discovery.
    let mut create = Vec::new();
    for id in ["slot-holder", "resource-consumer"] {
        let session = engine.post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":id})).await;
        create.push(session["session_id"].as_str().unwrap().to_owned());
    }
    let first = engine.post("/sessions/inputs/submit", json!({
        "session_id":create[0], "request_id":"hold", "input":{"kind":"message","text":"Hold the slot."},
        "config":{"agent":{"name":MAIN,"model_policy":{"model_id":"holder"}},
                  "models":[model.model("holder","slot-holder")],
                  "permission":{"preset":"workspace_default"}},
    })).await;
    assert_eq!(first, json!({"status":"accepted","request_id":"hold"}));
    let holding = model.next().await;
    assert_eq!(holding.request["model"], "slot-holder");
    let source = mcp_source(ALPHA, &format!("{}/mcp?caps=all", fixture.origin));
    let admitted = engine.post("/sessions/inputs/submit", json!({
        "session_id":create[1], "request_id":"use", "input":{"kind":"message","text":"Resolve the declared MCP source."},
        "config":{"agent":{"name":MAIN,"model_policy":{"model_id":"consumer"}},
                  "models":[model.model("consumer","resource-consumer")],
                  "permission":{"preset":"workspace_default"},"mcps":[source]},
    })).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"use"}));
    assert!(fixture.methods().is_empty(), "config admission contacted MCP");
    assert!(engine.sources(&create[1], MAIN).is_empty());
    holding.finish("Release the slot.");

    let first_use = model.next().await;
    assert_eq!(first_use.request["model"], "resource-consumer");
    assert_eq!(fixture.methods(), ["initialize", "notifications/initialized", "tools/list",
        "resources/list", "prompts/list"]);
    assert!(declared_tools(&first_use.request).contains(&format!("{ALPHA}__ping")));
    for resource in ["devices", "models", "skills"] {
        for suffix in ["", "/list"] {
            for method in [reqwest::Method::GET, reqwest::Method::POST] {
                let response = engine.client.request(method.clone(), format!("{}/v1/{resource}{suffix}", engine.url))
                    .bearer_auth(&engine.token).json(&json!({})).send().await.unwrap();
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {resource}{suffix}");
                assert_eq!(response.json::<Value>().await.unwrap()["error"], "NOT_FOUND");
            }
        }
    }
    first_use.finish("Done.");
    engine.stop().await;
}

#[tokio::test]
async fn deployment_rejects_resource_sections_before_opening_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("engine.json");
    for (section, resource) in [
        ("devices", json!({"list":[{"id":"build","type":"local"}]})),
        ("provider", json!({"type":"openai-responses"})),
    ] {
        let mut deployment = Engine::deployment(dir.path(), 1);
        deployment[section] = resource;
        fs::write(&path, deployment.to_string()).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment()).current_dir(dir.path()).arg("--config").arg(&path)
            .stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
        let output = timeout(BUDGET, child.wait_with_output()).await.unwrap().unwrap();
        assert_eq!(output.status.code(), Some(2), "{section}");
        assert!(output.stdout.is_empty(), "{section} reached readiness");
        assert!(String::from_utf8(output.stderr).unwrap().contains("deployment: unknown setting"), "{section}");
        assert!(!dir.path().join("capability.db").exists(), "{section} opened the store");
    }
}

// @scenario mcp-capability-declarations@cc24b8085ceb19e9
#[tokio::test]
async fn declared_capabilities_shape_the_catalogue_and_invalid_shapes_fail_before_listing() {
    let fixture = McpFixture::start(0).await;
    let mut model = Responses::start().await;
    let engine = Engine::start().await;

    for (mode, expected, methods) in [
        (
            "caps=resources",
            vec![format!("{ALPHA}__resource_read")],
            vec!["initialize", "notifications/initialized", "resources/list"],
        ),
        (
            "caps=prompts",
            vec![format!("{ALPHA}__prompt_review")],
            vec!["initialize", "notifications/initialized", "prompts/list"],
        ),
        (
            "caps=all",
            vec![
                format!("{ALPHA}__ping"),
                format!("{ALPHA}__prompt_review"),
                format!("{ALPHA}__resource_read"),
            ],
            vec![
                "initialize",
                "notifications/initialized",
                "tools/list",
                "resources/list",
                "prompts/list",
            ],
        ),
    ] {
        let before = fixture.methods().len();
        let url = format!("{}/mcp?{mode}&case={}", fixture.origin, expected[0]);
        let created = engine
            .post(
                "/sessions/create",
                json!({"main_agent_id":MAIN,"request_id":format!("create-{mode}")}),
            )
            .await;
        let session = created["session_id"].as_str().unwrap().to_owned();
        engine
            .post(
                "/sessions/inputs/submit",
                json!({
                    "session_id":session,"request_id":format!("first-{mode}"),
                    "input":{"kind":"message","text":"Prepare the fixture catalogue."},
                    "config":{"agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
                              "models":[model.model("parent","parent")],
                              "permission":{"preset":"full_auto"},
                              "mcps":[mcp_source(ALPHA, &url)]},
                }),
            )
            .await;
        let turn = model.next().await;
        assert_eq!(
            declared_tools(&turn.request),
            expected,
            "{mode} sources={:?}",
            engine.sources(&session, MAIN)
        );
        let source = &engine.sources(&session, MAIN)[0];
        assert_eq!(source["name"], ALPHA, "{mode}");
        assert_eq!(source["status"], "ok", "{mode}");
        if mode.contains("caps=all") {
            // The tools page's protocol marker is recorded with the catalogue.
            assert_eq!(source["detail"]["protocol"], "anywhere-v2", "{mode}");
        }
        if mode.contains("resources") {
            assert_eq!(
                declaration(&turn.request, &format!("{ALPHA}__resource_read"))["parameters"]["properties"]["uri"]["enum"],
                json!([FIRST]),
                "{mode} records the URIs read at discovery time"
            );
        }
        if mode.contains("prompts") {
            assert_eq!(
                declaration(&turn.request, &format!("{ALPHA}__prompt_review"))["parameters"]["required"],
                json!(["topic"]),
                "{mode}"
            );
        }
        assert_eq!(
            fixture.methods()[before..],
            methods,
            "each declared capability lists exactly its own catalogue ({mode})"
        );
        turn.finish("prepared");
    }

    // An empty capability object is explicit support with an empty catalogue;
    // a non-object shape is rejected before any list call is sent.
    for (mode, reason, methods) in [
        (
            "caps=none",
            "mcp_unsupported",
            vec!["initialize", "notifications/initialized"],
        ),
        ("caps=badtop", "mcp_invalid_response", vec!["initialize"]),
        ("caps=toolnotobject", "mcp_invalid_response", vec!["initialize"]),
    ] {
        let before = fixture.methods().len();
        let url = format!("{}/mcp?{mode}&case={}", fixture.origin, reason);
        let created = engine
            .post(
                "/sessions/create",
                json!({"main_agent_id":MAIN,"request_id":format!("create-{mode}")}),
            )
            .await;
        let session = created["session_id"].as_str().unwrap().to_owned();
        engine
            .post(
                "/sessions/inputs/submit",
                json!({
                    "session_id":session,"request_id":format!("first-{mode}"),
                    "input":{"kind":"message","text":"Prepare the fixture catalogue."},
                    "config":{"agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
                              "models":[model.model("parent","parent")],
                              "permission":{"preset":"full_auto"},
                              "mcps":[mcp_source(ALPHA, &url)]},
                }),
            )
            .await;
        let turn = model.next().await;
        assert!(
            declared_tools(&turn.request).is_empty(),
            "{mode} must not declare catalogue tools"
        );
        let source = &engine.sources(&session, MAIN)[0];
        assert_eq!(source["status"], "failed", "{mode}");
        assert_eq!(source["reason"], reason, "{mode}");
        assert!(source["tools"].is_null(), "{mode} must not record tools");
        assert_eq!(fixture.methods()[before..], methods, "{mode}");
        turn.finish("handled");
    }
    engine.stop().await;
}

// A Run parked on a suspended MCP tool restores its recorded catalogue after a
// process restart and never lists the server again (TS-05).
// @scenario mcp-capability-declarations@cc24b8085ceb19e9
#[tokio::test]
async fn a_restarted_run_declares_tools_from_the_record_without_relisting_the_server() {
    let fixture = McpFixture::start(0).await;
    let mut model = Responses::start().await;
    let engine = Engine::start().await;
    let url = format!("{}/mcp?caps=all&case=rebuild", fixture.origin);
    let created = engine
        .post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":"create-rebuild"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session,"request_id":"first-rebuild",
                "input":{"kind":"message","text":"Park on the fixture gate."},
                "config":{"agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
                          "models":[model.model("parent","parent")],
                          "permission":{"preset":"full_auto"},
                          "mcps":[mcp_source(ALPHA, &url)]},
            }),
        )
        .await;
    let turn = model.next().await;
    assert_eq!(declared_tools(&turn.request), vec![
        format!("{ALPHA}__ping"),
        format!("{ALPHA}__prompt_review"),
        format!("{ALPHA}__resource_read"),
    ]);
    turn.tool("hold-call", &format!("{ALPHA}__ping"), &json!({"hold":"true"}));
    let parked = timeout(BUDGET, async {
        loop {
            let rows = engine.journal(&session, MAIN);
            if rows.iter().any(|(_, kind, _)| kind == "wait.started") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("external wait");
    let block_id = parked
        .iter()
        .find(|(_, kind, _)| kind == "wait.started")
        .map(|(_, _, row)| row["block_id"].as_str().unwrap().to_owned())
        .unwrap();
    let listed_before = fixture.methods().iter().filter(|m| m.as_str() == "tools/list").count();
    assert_eq!(listed_before, 1);

    let engine = engine.restart().await;
    let receipt = engine.post(
        "/sessions/blocks/respond",
        json!({"session_id":session,"block_id":block_id,
               "response":{"kind":"tool_result","outcome":"resolved","content":"gate answer"}}),
    ).await;
    assert_eq!(receipt, json!({"status":"recorded","block_id":block_id}));
    let turn = model.next().await;
    assert_eq!(
        declared_tools(&turn.request),
        vec![
            format!("{ALPHA}__ping"),
            format!("{ALPHA}__prompt_review"),
            format!("{ALPHA}__resource_read"),
        ],
        "the recorded catalogue reaches the next model request"
    );
    let output = turn.request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == "hold-call")
        .unwrap();
    assert_eq!(output["output"].as_str().unwrap().split_once('>').unwrap().1, "gate answer</tool-result>");
    turn.finish("restored and finished");
    let listed_after = fixture.methods().iter().filter(|m| m.as_str() == "tools/list").count();
    assert_eq!(listed_after, 1, "rebuilding from the record must not list the server");
    let ended = timeout(BUDGET, async {
        loop {
            let rows = engine.journal(&session, MAIN);
            if rows.iter().any(|(_, kind, _)| kind == "run.ended") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run completes after the restore");
    assert_eq!(
        ended.iter().find(|(_, kind, _)| kind == "run.ended").unwrap().2["outcome"],
        "completed"
    );
    engine.stop().await;
}

// Runs sharing one pooled connection still record their own catalogue per
// source name, re-probe failed names only across Runs, and stamp every call
// with the calling Run's identity (TL-22, TL-23, TS-06).
// @scenario mcp-pool-discovery-context@a8cd385e30ff0870
#[tokio::test]
async fn shared_connection_discovers_per_run_and_stamps_each_call_with_its_own_identity() {
    let fixture = McpFixture::start(0).await;
    let mut model = Responses::start().await;
    let engine = Engine::start().await;
    let shared = format!("{}/mcp?caps=all&case=pool", fixture.origin);
    let dead = "http://127.0.0.1:1/mcp";
    let parent = model.model("parent", "parent");
    let config = |gamma_url: &str| {
        json!({
            "agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
            "models":[parent],
            "permission":{"preset":"full_auto"},
            "mcps":[
                mcp_source(ALPHA, &shared),
                mcp_source(GAMMA, gamma_url),
            ],
        })
    };
    let created = engine
        .post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":"create-pool"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session,"request_id":"first-pool",
                "input":{"kind":"message","text":"Discover and read."},
                "config":config(dead),
            }),
        )
        .await;

    // Run 1, turn 1: alpha succeeds against the growth list's first state and
    // gamma fails without ever producing a tool.
    let turn = model.next().await;
    assert_eq!(declared_tools(&turn.request), vec![
        format!("{ALPHA}__ping"),
        format!("{ALPHA}__prompt_review"),
        format!("{ALPHA}__resource_read"),
    ]);
    let batches = engine.resolved_batches(&session, MAIN);
    assert_eq!(batches.len(), 1, "one discovery batch in Run 1");
    let alpha = batches[0].iter().find(|s| s["name"] == ALPHA).unwrap();
    assert_eq!(alpha["status"], "ok");
    let alpha_tools = alpha["tools"].as_array().unwrap();
    let alpha_resource = alpha_tools.iter().find(|t| t["name"] == format!("{ALPHA}.resource_read")).unwrap();
    assert_eq!(
        alpha_resource["input_schema"]["properties"]["uri"]["enum"],
        json!([FIRST]),
        "alpha records the list as it was at its own discovery time"
    );
    let gamma = batches[0].iter().find(|s| s["name"] == GAMMA).unwrap();
    assert_eq!(gamma["status"], "failed");
    assert_eq!(gamma["reason"], "mcp_unreachable");
    assert_eq!(fixture.handshakes(), 1, "one handshake for the pooled connection");
    assert_eq!(fixture.listings.load(Ordering::SeqCst), 1);
    turn.tool("call-1", &format!("{ALPHA}__ping"), &json!({}));

    // Turn 2 is still an open model call when the follow-up configuration is
    // delivered, so it can only take effect at the next step boundary. Another
    // tool call keeps this Run alive across that boundary.
    let turn = model.next().await;
    let with_beta = json!({
        "agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
        "models":[model.model("parent","parent")],
        "permission":{"preset":"full_auto"},
        "mcps":[
            mcp_source(ALPHA, &shared),
            mcp_source(BETA, &shared),
            mcp_source(GAMMA, gamma_dead_again()),
        ],
    });
    engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session,"request_id":"add-beta",
                "input":{"kind":"message","text":"Add a source name at the step boundary."},
                "config":with_beta,
            }),
        )
        .await;
    turn.tool("call-2", &format!("{ALPHA}__ping"), &json!({}));

    // Turn 3: the boundary discovered only the new name through the SAME
    // connection; the failed name kept its recorded failure.
    let turn = model.next().await;
    assert_eq!(declared_tools(&turn.request), vec![
        format!("{ALPHA}__ping"),
        format!("{ALPHA}__prompt_review"),
        format!("{ALPHA}__resource_read"),
        format!("{BETA}__ping"),
        format!("{BETA}__prompt_review"),
        format!("{BETA}__resource_read"),
    ], "beta joins and gamma stays failed within the Run");
    let batches = engine.resolved_batches(&session, MAIN);
    assert_eq!(batches.len(), 2, "the boundary batch covers only beta");
    assert_eq!(batches[1].len(), 1);
    assert_eq!(batches[1][0]["name"], BETA);
    assert_eq!(batches[1][0]["status"], "ok");
    let beta_tools = batches[1][0]["tools"].as_array().unwrap();
    let beta_resource = beta_tools.iter().find(|t| t["name"] == format!("{BETA}.resource_read")).unwrap();
    assert_eq!(
        beta_resource["input_schema"]["properties"]["uri"]["enum"],
        json!([FIRST, LATER]),
        "beta reads the grown list at its own discovery time"
    );
    assert_eq!(fixture.handshakes(), 1, "the shared connection never re-handshakes");
    assert_eq!(fixture.listings.load(Ordering::SeqCst), 2);
    turn.tool("call-3", &format!("{BETA}__ping"), &json!({}));

    // Turn 4 finishes Run 1; this Run's identity reached every MCP call.
    let turn = model.next().await;
    turn.finish("run one done");
    let run_one = timeout(BUDGET, async {
        loop {
            let rows = engine.journal(&session, MAIN);
            let started = rows.iter().find(|(_, kind, _)| kind == "run.started");
            let has_ended = rows.iter().any(|(_, kind, _)| kind == "run.ended");
            if let (Some(started), true) = (started, has_ended) {
                break started.2["run_id"].as_str().unwrap().to_owned();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Run 1 completes");
    let calls = fixture.calls();
    assert_eq!(calls.len(), 3);
    for meta in &calls {
        assert_eq!(meta["session_id"], session);
        assert_eq!(meta["agent_id"], MAIN);
        assert_eq!(meta["run_id"], run_one, "every call carries this Run's identity");
        assert_eq!(meta["role"], "main");
    }
    assert_ne!(calls[0]["call_id"], calls[1]["call_id"]);

    // Run 2 re-probes every source fresh: gamma now succeeds through the same
    // pooled connection and the refreshed catalogue is declared again.
    let repaired = json!({
        "agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
        "models":[parent],
        "permission":{"preset":"full_auto"},
        "mcps":[
            mcp_source(ALPHA, &shared),
            mcp_source(BETA, &shared),
            mcp_source(GAMMA, &shared),
        ],
    });
    engine
        .post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session,"request_id":"second-run",
                "input":{"kind":"message","text":"Read through gamma now."},
                "config":repaired,
            }),
        )
        .await;
    let turn = model.next().await;
    assert_eq!(declared_tools(&turn.request), vec![
        format!("{ALPHA}__ping"),
        format!("{ALPHA}__prompt_review"),
        format!("{ALPHA}__resource_read"),
        format!("{BETA}__ping"),
        format!("{BETA}__prompt_review"),
        format!("{BETA}__resource_read"),
        format!("{GAMMA}__ping"),
        format!("{GAMMA}__prompt_review"),
        format!("{GAMMA}__resource_read"),
    ]);
    let batches = engine.resolved_batches(&session, MAIN);
    let last = &batches[batches.len() - 1];
    assert_eq!(last.len(), 3, "a fresh Run re-probes all source names");
    assert!(last.iter().all(|source| source["status"] == "ok"));
    assert_eq!(fixture.handshakes(), 1, "still the same pooled connection");
    assert_eq!(fixture.listings.load(Ordering::SeqCst), 5, "three fresh listings");

    let run_two_row = engine
        .journal(&session, MAIN)
        .into_iter()
        .filter(|(_, kind, _)| kind == "run.started")
        .last()
        .unwrap();
    let run_two = run_two_row.2["run_id"].as_str().unwrap().to_owned();
    turn.tool("call-4", &format!("{GAMMA}__ping"), &json!({}));
    let turn = model.next().await;
    let meta = &fixture.calls()[3];
    assert_eq!(meta["run_id"], run_two, "the later Run carries its own identity");
    assert_ne!(meta["run_id"], run_one);
    turn.finish("run two done");
    timeout(BUDGET, async {
        loop {
            let rows = engine.journal(&session, MAIN);
            if rows.iter().filter(|(_, kind, _)| kind == "run.ended").count() == 2 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Run 2 completes");
    engine.stop().await;
}

fn gamma_dead_again() -> &'static str {
    // The follow-up configuration keeps the failed name failing on purpose:
    // within the Run it must not be re-probed even though the URL changed.
    "http://127.0.0.1:2/mcp"
}

// A reconnected server re-handshakes and the new capabilities replace the old
// catalogue; the previous connection's declaration cache never survives.
// @scenario mcp-capability-declarations@cc24b8085ceb19e9
#[tokio::test]
async fn a_reconnected_server_declares_its_new_capabilities_without_the_old_cache() {
    let fixture = McpFixture::start(1).await;
    let mut model = Responses::start().await;
    let engine = Engine::start().await;
    let url = format!("{}/mcp?caps=flip&case=flip", fixture.origin);
    let parent = model.model("parent", "parent");
    let created = engine
        .post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":"create-flip"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    let message = |request_id: &str| {
        json!({
            "session_id":session,"request_id":request_id,
            "input":{"kind":"message","text":"Prepare the catalogue."},
            "config":{"agent":{"name":MAIN,"model_policy":{"model_id":"parent"}},
                      "models":[parent],
                      "permission":{"preset":"full_auto"},
                      "mcps":[mcp_source(ALPHA, &url)]},
        })
    };
    engine
        .post("/sessions/inputs/submit", message("first-flip"))
        .await;
    let turn = model.next().await;
    assert_eq!(declared_tools(&turn.request), vec![format!("{ALPHA}__resource_read")]);
    turn.finish("first pass done");
    timeout(BUDGET, async {
        loop {
            if engine.journal(&session, MAIN).iter().any(|(_, kind, _)| kind == "run.ended") {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first Run completes");

    let engine = engine.restart().await;
    let before = fixture.methods().len();
    engine
        .post("/sessions/inputs/submit", message("second-flip"))
        .await;
    let turn = model.next().await;
    assert_eq!(
        declared_tools(&turn.request),
        vec![format!("{ALPHA}__prompt_review")],
        "the reconnected server's prompts capability replaces the resource catalogue"
    );
    assert_eq!(fixture.handshakes(), 2, "a new process re-handshakes");
    assert_eq!(
        fixture.methods()[before..],
        ["initialize", "notifications/initialized", "prompts/list"],
        "only the newly declared capability is listed"
    );
    turn.finish("second pass done");
    engine.stop().await;
}
