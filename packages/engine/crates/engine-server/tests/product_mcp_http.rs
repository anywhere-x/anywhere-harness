//! Real model HTTP and product Streamable HTTP MCP through a fresh Engine process.
//! @proves TL-07 TL-08 TL-09 TL-10 TS-03 TS-05 A-04 A-08 SK-08 W-02
// @scenario question-answer-body@ae60c4bff8932b50
// @scenario product-callback-races@e202266f73a798f3
// @scenario toolsource-prepare-resume@498cac44752af72c

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

use std::{convert::Infallible, fs, path::Path, process::Stdio, sync::{Arc, Mutex}, time::{Duration, UNIX_EPOCH}};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{Request, Response, StatusCode, body::{Bytes, Frame, Incoming}, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use rand::rngs::OsRng;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{Oaep, RsaPrivateKey, RsaPublicKey, pkcs1v15::SigningKey, pkcs8::{DecodePrivateKey, DecodePublicKey}, signature::{SignatureEncoding, Signer}};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{io::{AsyncBufReadExt, AsyncWriteExt, BufReader}, net::TcpListener, process::{Child, Command}, sync::Semaphore, task::JoinHandle, time::{sleep, timeout}};
use zeroize::Zeroizing;

#[path = "product_mcp_http/tool_source_manifest.rs"]
mod tool_source_manifest;
#[path = "product_mcp_http/tool_source_runtime.rs"]
mod tool_source_runtime;
#[path = "product_mcp_http/initialization_sse.rs"]
mod initialization_sse;
#[path = "product_mcp_http/transport_negotiation.rs"]
mod transport_negotiation;
#[path = "product_mcp_http/tool_result_offload.rs"]
mod tool_result_offload;
#[path = "product_mcp_http/tool_title.rs"]
mod tool_title;
#[path = "product_mcp_http/wait_timeout.rs"]
mod wait_timeout;

const LIMIT: Duration = Duration::from_secs(30);
const PRODUCT: &str = "fixture-http-mcp";
const TOOL: &str = "choose_fixture_value";
const MODEL_TOOL: &str = "fixture__choose_fixture_value";
const UNKNOWN_INPUT_TOOL: &str = "fixture__unsupported_input";
const UNKNOWN_INPUT_CALL: &str = "unsupported-input-call";
const INPUT_PROJECTION_MODE: &str = "input-projection";
const STATE_PROJECTION_MODE: &str = "state-projection";
const INPUT_READER: &str = "read_fixture_value";
const INDEPENDENT: &str = "independent";
const CALL: &str = "fixture-call";
const VERSION: &str = "2025-06-18";
const ANSWER: &str = "  fixture selection ✓  ";

fn block() -> Value {
    json!({"kind":"fixture_selection","payload":{"nested":{"options":[1,2]}}})
}

fn schema() -> Value {
    json!({"type":"object","properties":{"subject":{"type":"string"}},"required":["subject"],"additionalProperties":false})
}

fn unsupported_input_tool(name: &str) -> Value {
    json!({
        "name":name, "inputSchema":schema(),
        "annotations":{"readOnlyHint":true},
        "_meta":{"anywhere/input":{"protocol":"anywhere-v99"}},
    })
}

fn input_version_tools(tool: Value) -> Value {
    json!([tool, unsupported_input_tool("unsupported_input"),
        {"name":"paired__tool","inputSchema":schema(),"annotations":{"readOnlyHint":true}},
        unsupported_input_tool("paired.tool")])
}

#[derive(Default)]
struct Captures {
    methods: Vec<String>,
    tool_params: Vec<Value>,
    models: Vec<Value>,
}

struct Fixture {
    origin: String,
    credential: Zeroizing<String>,
    captures: Arc<Mutex<Captures>>,
    manifest_turns: Arc<Semaphore>,
    title_finish: Arc<Semaphore>,
    listener: JoinHandle<()>,
}

impl Fixture {
    async fn start() -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", socket.local_addr().unwrap());
        let credential = Zeroizing::new(format!("Bearer fixture-{:032x}", rand::random::<u128>()));
        let captures = Arc::new(Mutex::new(Captures::default()));
        let manifest_turns = Arc::new(Semaphore::new(0));
        let title_finish = Arc::new(Semaphore::new(0));
        let listener = tokio::spawn({
            let captures = Arc::clone(&captures);
            let manifest_turns = Arc::clone(&manifest_turns);
            let title_finish = Arc::clone(&title_finish);
            let credential = credential.clone();
            async move {
                while let Ok((stream, _)) = socket.accept().await {
                    let captures = Arc::clone(&captures);
                    let manifest_turns = Arc::clone(&manifest_turns);
                    let title_finish = Arc::clone(&title_finish);
                    let credential = credential.clone();
                    tokio::spawn(async move {
                        let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service_fn(move |request| {
                            reply(request, Arc::clone(&captures), credential.clone(),
                                Arc::clone(&manifest_turns), Arc::clone(&title_finish))
                        })).await;
                    });
                }
            }
        });
        Self { origin, credential, captures, manifest_turns, title_finish, listener }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

async fn reply(
    request: Request<Incoming>,
    captures: Arc<Mutex<Captures>>,
    credential: Zeroizing<String>,
    manifest_turns: Arc<Semaphore>,
    title_finish: Arc<Semaphore>,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Infallible> {
    let (parts, incoming) = request.into_parts();
    let mcp = parts.uri.path() == "/mcp";
    if mcp && parts.headers.get("authorization").and_then(|value| value.to_str().ok()) != Some(credential.as_str()) {
        return Ok(response(StatusCode::UNAUTHORIZED, "application/json", "{}").map(BodyExt::boxed_unsync));
    }
    if mcp && parts.method == hyper::Method::DELETE {
        return Ok(response(StatusCode::METHOD_NOT_ALLOWED, "application/json", "").map(BodyExt::boxed_unsync));
    }
    let body: Value = serde_json::from_slice(&incoming.collect().await.unwrap().to_bytes()).unwrap();
    let mode = parts.uri.query();
    if mcp && mode == Some("stall") && body["method"] == "tools/call" {
        {
            let mut captures = captures.lock().unwrap();
            captures.methods.push("tools/call".to_owned());
            captures.tool_params.push(body["params"].clone());
        }
        return std::future::pending().await;
    }
    if mcp && mode == Some(STATE_PROJECTION_MODE) && body["method"] == "tools/call" {
        match body["params"]["name"].as_str() {
            Some(TOOL) => {
                timeout(LIMIT, manifest_turns.acquire()).await
                    .expect("independent call must reach MCP while the writer is open")
                    .unwrap().forget();
            }
            Some(INDEPENDENT) => manifest_turns.add_permits(1),
            _ => {}
        }
    }
    if !mcp && mode == Some("tool-manifest") {
        assert_eq!(parts.uri.path(), "/v1/responses");
        return Ok(tool_source_manifest::model_reply(body, &captures, &manifest_turns).await.map(BodyExt::boxed_unsync));
    }
    if !mcp && mode == Some("tool-manifest-delta") {
        assert_eq!(parts.uri.path(), "/v1/responses");
        return Ok(tool_source_manifest::delta_model_reply(body, &captures, &manifest_turns).await.map(BodyExt::boxed_unsync));
    }
    if !mcp && tool_title::is_mode(mode) {
        let first_turn = !body["input"].as_array().is_some_and(|input| input.iter().any(|item| item["type"] == "function_call_output"));
        if first_turn {
            use futures_util::StreamExt;

            captures.lock().unwrap().models.push(body.clone());
            let identity = futures_util::stream::iter([Ok(Frame::data(Bytes::from(tool_title::identity_event())))]);
            let finish = futures_util::stream::once(async move {
                title_finish.acquire().await.expect("release the title model response").forget();
                let remaining = tool_title::arguments_events()
                    + &event("response.completed", json!({"response":{"status":"completed"}}));
                Ok(Frame::data(Bytes::from(remaining)))
            });
            return Ok(Response::builder()
                .header("content-type", "text/event-stream")
                .body(StreamBody::new(identity.chain(finish)).boxed_unsync())
                .unwrap());
        }
    }
    let mut captures = captures.lock().unwrap();
    if mcp {
        let method = body["method"].as_str().unwrap();
        captures.methods.push(method.to_owned());
        let result = match method {
            "notifications/cancelled" => return Ok(response(StatusCode::ACCEPTED, "application/json", "").map(BodyExt::boxed_unsync)),
            "tools/list" if mode == Some("bad-list") => return Ok(response(StatusCode::SERVICE_UNAVAILABLE, "application/json", "").map(BodyExt::boxed_unsync)),
            "initialize" => json!({"protocolVersion":VERSION,"capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}),
            "notifications/initialized" => return Ok(response(StatusCode::ACCEPTED, "application/json", "").map(BodyExt::boxed_unsync)),
            "tools/list" => {
                let title = if mode == Some("tool-manifest-next") { "Replacement selection" } else { "Fixture selection" };
                let schema = if mode == Some(tool_source_runtime::DIAGNOSTICS_MODE) {
                    tool_source_runtime::diagnostics_schema()
                } else {
                    mode.and_then(tool_source_runtime::dialect_schema).unwrap_or_else(schema)
                };
                // `title-absent` reports no title at all: nothing may invent one.
                let mut tool = json!({"name":TOOL,"description":"Get a fixture selection","inputSchema":schema,
                    "annotations":{"readOnlyHint":true,"x-fixture-private":"adapter only"}});
                if let Some(title) = tool_title::listed_title(mode, title) {
                    tool["title"] = json!(title);
                }
                match mode {
                    Some("input-version") => json!({"tools":input_version_tools(tool)}),
                    Some(INPUT_PROJECTION_MODE | STATE_PROJECTION_MODE) => {
                        if mode == Some(STATE_PROJECTION_MODE) {
                            tool["_meta"] = json!({"anywhere/input":{"protocol":"anywhere-v1",
                                "state_writes":["cursor","private_field"]}});
                        }
                        let mut catalogue = json!({"tools":[tool, {
                            "name":INPUT_READER,"inputSchema":schema,"annotations":{"readOnlyHint":true},
                            "_meta":{"anywhere/input":{"protocol":"anywhere-v1",
                                "context_fields":["session_id","call_id","workspace_id","workspace_device","workspace_cwd"],
                                "state_reads":{"fixture.choose_fixture_value":["cursor","missing"]}}},
                        }]});
                        if mode == Some(INPUT_PROJECTION_MODE) {
                            catalogue["_meta"] = json!({"protocol":"anywhere-v2"});
                        } else {
                            catalogue["tools"].as_array_mut().unwrap().push(json!({
                                "name":INDEPENDENT,"inputSchema":schema,
                                "annotations":{"readOnlyHint":true},
                            }));
                        }
                        catalogue
                    }
                    Some("anywhere-suspended") => json!({"tools":[tool]}),
                    Some(wait_timeout::TIMEOUT_MODE | wait_timeout::NO_SENTENCE_MODE | wait_timeout::BAD_SENTENCE_MODE) =>
                        json!({"tools":[tool],"_meta":{"protocol":"anywhere-v2"}}),
                    Some("plain") => json!({"tools":[tool],"_meta":{"protocol":"anywhere-v3"}}),
                    _ => json!({"tools":[tool],"_meta":{"protocol":"anywhere-v2"}}),
                }
            },
            "tools/call" => {
                captures.tool_params.push(body["params"].clone());
                if mode == Some("input-version") {
                    json!({"content":[{"type":"text","text":"Sibling tool completed"}]})
                } else if mode == Some(INPUT_PROJECTION_MODE) {
                    let mut result = json!({"content":[{"type":"text","text":"Fixture completed"}],
                        "_meta":{"outcome":"completed"}});
                    if body["params"]["name"] == TOOL {
                        result["_meta"]["state"] = json!({"cursor":"legacy-only"});
                    }
                    result
                } else if mode == Some(STATE_PROJECTION_MODE) {
                    let mut result = json!({"content":[{"type":"text","text":"Fixture completed"}],
                        "_meta":{"protocol":"anywhere-v1","outcome":"completed"}});
                    if body["params"]["name"] == TOOL {
                        result["_meta"]["state"] = json!({"cursor":null,"private_field":"not requested"});
                    }
                    result
                } else if mode == Some("anywhere-suspended") {
                    json!({"content":[],"_meta":{"protocol":"anywhere-v1","outcome":"suspended","block":block()}})
                } else if let Some(block) = wait_timeout::block_for(mode) {
                    json!({"content":[],"_meta":{"outcome":"suspended","block":block}})
                } else if mode == Some("anywhere-unknown") {
                    json!({"content":[],"_meta":{"protocol":"anywhere-v99","outcome":"suspended","block":block()}})
                } else if mode == Some("anywhere-invalid") {
                    json!({"content":[],"_meta":{"protocol":"anywhere-v1","outcome":"completed","block":block()}})
                } else if mode == Some(tool_source_runtime::MODE) {
                    tool_source_runtime::tool_reply(&body["params"])
                } else if mode == Some(tool_title::MODE) || tool_title::is_mode(mode) {
                    tool_title::tool_reply()
                } else if mode == Some(tool_result_offload::MODE) {
                    tool_result_offload::tool_reply(body["params"]["arguments"]["subject"].as_str().unwrap())
                } else if mode.is_some_and(|mode| tool_result_offload::is_edge_mode(mode)) {
                    tool_result_offload::tool_reply(body["params"]["arguments"]["subject"].as_str().unwrap())
                } else if matches!(mode, Some(tool_source_runtime::DIAGNOSTICS_MODE | tool_source_runtime::REWRITE_MODE |
                    tool_source_runtime::DRAFT07_MODE | tool_source_runtime::DEFAULT_DIALECT_MODE)) {
                    // A plain completed answer: the diagnostics tests care only
                    // that the valid call is the one that reaches the server.
                    json!({"content":[{"type":"text","text":tool_source_runtime::DIAGNOSTICS_RESULT}],
                        "_meta":{"outcome":"completed"}})
                } else if body["params"]["_meta"]["permission"]["presence"] == "unattended" {
                    json!({"isError":true,"content":[{"type":"text","text":"The fixture is unattended."}]})
                } else {
                    json!({"content":[],"_meta":{"outcome":"suspended","block":block()}})
                }
            }
            _ => panic!("unexpected fixture RPC method {method}"),
        };
        let envelope = json!({"jsonrpc":"2.0","id":body["id"],"result":result});
        if method == "tools/list" {
            return Ok(response(StatusCode::OK, "text/event-stream", format!("event: message\r\ndata: {envelope}\r\n\r\n")).map(BodyExt::boxed_unsync));
        }
        return Ok(response(StatusCode::OK, "application/json", envelope.to_string()).map(BodyExt::boxed_unsync));
    }
    assert_eq!(parts.uri.path(), "/v1/responses");
    captures.models.push(body.clone());
    if mode == Some("compaction-catalogue") {
        let text = if body["tool_choice"] == "none" {
            "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nFixture reply\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone"
        } else {
            "Fixture reply"
        };
        let events = event("response.output_text.delta", json!({"delta":text}));
        return Ok(response(StatusCode::OK, "text/event-stream", events + &event(
            "response.completed",
            json!({"response":{"status":"completed","usage":{"input_tokens":41,"output_tokens":8}}}),
        )).map(BodyExt::boxed_unsync));
    }
    let prior_result = body["input"].as_array().unwrap().iter().any(|item| item["type"] == "function_call_output");
    let events = if mode == Some("input-version") && !prior_result {
        [
            (0, UNKNOWN_INPUT_CALL, UNKNOWN_INPUT_TOOL),
            (1, CALL, MODEL_TOOL),
            (2, "paired-call", "fixture__paired__tool"),
        ].into_iter().map(|(index, id, name)| event("response.output_item.done", json!({
            "output_index": index, "item":{"type":"function_call","call_id":id,"name":name,"arguments":"{\"subject\":\"alpha\"}"},
        }))).collect()
    } else if mode == Some(STATE_PROJECTION_MODE) && !prior_result {
        [(CALL, MODEL_TOOL), ("read-fixture", "fixture__read_fixture_value"),
            ("independent-fixture", "fixture__independent")]
            .into_iter().enumerate().map(|(index, (id, name))| event("response.output_item.done", json!({
                "output_index":index,"item":{"type":"function_call","call_id":id,
                    "name":name,"arguments":"{\"subject\":\"alpha\"}"},
            }))).collect()
    } else if mode == Some(INPUT_PROJECTION_MODE) && captures.models.len() == 2 {
        event("response.output_item.done", json!({"output_index":0,"item":{"type":"function_call",
            "call_id":"read-fixture","name":format!("fixture__{INPUT_READER}"),"arguments":"{\"subject\":\"alpha\"}"}}))
    } else if mode == Some(tool_source_runtime::MODE) {
        tool_source_runtime::model_output(captures.models.len())
    } else if mode == Some(tool_result_offload::MODE) {
        tool_result_offload::model_output(captures.models.len())
    } else if mode.is_some_and(|mode| tool_result_offload::is_edge_mode(mode)) {
        tool_result_offload::edge_output(mode.unwrap(), captures.models.len(), &body)
    } else if mode == Some(tool_result_offload::READ_BATCH_MODE) {
        tool_result_offload::read_batch_output(captures.models.len())
    } else if mode == Some(tool_result_offload::READ_RECOVERY_MODE) {
        tool_result_offload::read_recovery_output(captures.models.len(), &body)
    } else if mode.is_some_and(|mode| mode == tool_source_runtime::DIAGNOSTICS_MODE || mode == tool_source_runtime::REWRITE_MODE) {
        tool_source_runtime::diagnostics_output(mode.unwrap(), captures.models.len())
    } else if mode == Some(tool_source_runtime::DRAFT07_MODE) {
        tool_source_runtime::dialect_output(captures.models.len())
    } else if !prior_result && body["tools"].as_array().is_some_and(|tools| tools.iter().any(|tool| tool["name"] == MODEL_TOOL)) {
        event("response.output_item.done", json!({"output_index":0,"item":{"type":"function_call","call_id":CALL,"name":MODEL_TOOL,"arguments":"{\"subject\":\"alpha\"}"}}))
    } else {
        event("response.output_text.delta", json!({"delta":"Fixture finished"}))
    };
    Ok(response(StatusCode::OK, "text/event-stream", events + &event("response.completed", json!({"response":{"status":"completed"}})))
        .map(BodyExt::boxed_unsync))
}

fn response(status: StatusCode, mime: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder().status(status).header("content-type", mime).body(Full::new(body.into())).unwrap()
}

fn event(kind: &str, mut payload: Value) -> String {
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}

struct EngineProcess {
    child: Child,
    origin: String,
    http: reqwest::Client,
}

impl EngineProcess {
    async fn start(directory: &Path, master: &str) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        if cfg!(windows) {
            command.env("TEMP", directory).env("TMP", directory).env("USERPROFILE", directory);
        }
        let mut child = command.env("MCP_FIXTURE_MASTER", master).current_dir(directory)
            .args(["--config", "engine.json", "--parent-control"])
            .stdin(Stdio::piped()).stdout(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
        let mut announcement = String::new();
        timeout(LIMIT, BufReader::new(child.stdout.take().unwrap()).read_line(&mut announcement)).await.unwrap().unwrap();
        let origin = announcement.trim_end().strip_prefix("Engine started: ").expect("fixture Engine listener").to_owned();
        let http = reqwest::Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(LIMIT).build().unwrap();
        Self { child, origin, http }
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> Value {
        let (status, payload) = self.post_with_status(path, token, body).await;
        assert_eq!(status, StatusCode::OK, "fixture request {path} failed");
        payload
    }

    async fn post_with_status(&self, path: &str, token: Option<&str>, body: Value) -> (StatusCode, Value) {
        let request = self.http.post(format!("{}{path}", self.origin)).json(&body);
        let request = token.map_or_else(|| request.try_clone().unwrap(), |token| request.try_clone().unwrap().bearer_auth(token));
        let response = request.send().await.unwrap();
        let status = response.status();
        let payload: Value = response.json().await.unwrap();
        (status, payload)
    }

    async fn stop(mut self) {
        self.child.stdin.take().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(LIMIT, self.child.wait()).await.unwrap().unwrap().success());
    }

    async fn observe(&self, token: &str, session: &str) -> (Value, reqwest::Response) {
        let opening = self.post("/sessions/timeline/read", Some(token),
            json!({"session_id":session,"agent_id":"m"})).await;
        let stream = self.http.post(format!("{}/sessions/updates/subscribe", self.origin))
            .bearer_auth(token)
            .json(&json!({
                "session_id":session,"agent_id":"m","observation_cursor":opening["observation_cursor"],
            }))
            .send().await.unwrap().error_for_status().unwrap();
        (opening["snapshot"].clone(), stream)
    }
}

fn jwt(private: &str) -> Zeroizing<String> {
    jwt_for(PRODUCT, private)
}

fn jwt_for(product: &str, private: &str) -> Zeroizing<String> {
    let key = RsaPrivateKey::from_pkcs8_pem(private).unwrap();
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":product,"aud":"anywhere-engine","iat":now,"exp":now+300,
        "product_auth_version":"1","product_key_version":"1",
    }).to_string());
    let input = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(key).sign(input.as_bytes());
    Zeroizing::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes())))
}

fn seal(transport_key: &str, clear: &str) -> Value {
    let key = RsaPublicKey::from_public_key_pem(transport_key).unwrap();
    let magic = b"AH2\0";
    let secret = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = key.encrypt(&mut OsRng, Oaep::new::<Sha256>(), secret.as_slice()).unwrap();
    let aead = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, secret.as_slice()).unwrap());
    let mut data = Zeroizing::new(clear.as_bytes().to_vec());
    aead.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(magic), &mut *data).unwrap();
    let wire = [magic.as_slice(), &wrapped, &nonce, &data].concat();
    json!({"$enc":URL_SAFE_NO_PAD.encode(wire)})
}

struct Fact {
    seq: i64,
    kind: String,
    run: String,
    step: Option<i64>,
    data: Value,
}

fn journal(db: &Connection, session: &str) -> Vec<Fact> {
    db.prepare_cached("SELECT seq, type, COALESCE(run_id,''), step, content FROM journal WHERE session_id=?1 ORDER BY seq").unwrap()
        .query_map([session], |row| Ok(Fact {
            seq: row.get(0)?,
            kind: row.get(1)?,
            run: row.get(2)?,
            step: row.get(3)?,
            data: serde_json::from_str(&row.get::<_, String>(4)?).unwrap(),
        }))
        .unwrap().collect::<rusqlite::Result<_>>().unwrap()
}

fn once<'a>(rows: &'a [Fact], kind: &str) -> &'a Fact {
    let mut matching = rows.iter().filter(|event| event.kind == kind);
    let first = matching.next().unwrap_or_else(|| panic!("missing {kind}"));
    assert!(matching.next().is_none(), "duplicate {kind}");
    first
}

async fn read_frame(stream: &mut reqwest::Response, body: &mut Vec<u8>) -> (String, Value) {
    loop {
        if let Some(end) = body.windows(2).position(|slice| slice == b"\n\n") {
            let raw: Vec<_> = body.drain(..end + 2).collect();
            let text = std::str::from_utf8(&raw).unwrap();
            if let Some(kind) = text.lines().find_map(|line| line.strip_prefix("event: ")) {
                let data = text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
                return (kind.to_owned(), serde_json::from_str(data).unwrap());
            }
        } else {
            body.extend_from_slice(&stream.chunk().await.unwrap().expect("agent SSE connection"));
        }
    }
}

// @proves CP-05 CP-12 TS-03 TS-05
// @scenario compaction-product-catalogue@c4670f4574506e46
#[tokio::test]
async fn compaction_only_resolves_the_same_product_tool_catalogue_without_calling_tools() {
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
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"compaction-catalogue"})).await;
    let session = session["session_id"].as_str().unwrap();
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"system_prompt":"Fixture system prefix",
            "context":{"reserve_ratio":0.00001},"tools":["Read"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
            "base_url":format!("{}/v1?compaction-catalogue", fixture.origin),"max_retries":0,
            "context_window_tokens":1_000_000}],
        "permission":{"preset":"workspace_default"},
        "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp", fixture.origin),
            "headers":{"Authorization":seal(public_key, &fixture.credential)}}],
    });
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    for (request_id, input, expected_ends) in [
        ("seed", json!({"kind":"message","text":"Original foldable fixture history"}), 1),
        ("maintenance", json!({"kind":"compact"}), 2),
    ] {
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":request_id,"input":input,"config":config,
        })).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":request_id}));
        timeout(LIMIT, async {
            loop {
                if journal(&db, session).iter().filter(|row| row.kind == "run.ended").count() == expected_ends {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("fixture execution reached its durable terminal record");
    }
    {
        let captured = fixture.captures.lock().unwrap();
        let [normal, summary] = captured.models.as_slice() else {
            panic!("expected exactly one ordinary model request and one summary");
        };
        let normal_tools = normal["tools"].as_array().unwrap();
        assert!(normal_tools.iter().any(|tool| tool["name"] == "Read"));
        assert_eq!(normal_tools.last().unwrap()["name"], MODEL_TOOL);
        assert_eq!(normal_tools.last().unwrap()["parameters"], schema());
        assert_eq!(summary["tools"], normal["tools"], "tool order and complete declarations must match");
        assert_eq!(summary["tool_choice"], "none");
        let summary_history = summary["input"].as_array().unwrap();
        assert!(summary_history.last().unwrap()["content"].as_str().unwrap().contains("context_compaction_request"));
        assert!(summary_history.iter().any(|item| item["content"].as_str().is_some_and(|text| text.contains("Original foldable fixture history"))));
        assert_eq!(captured.methods, ["initialize", "notifications/initialized", "tools/list", "tools/list"]);
        assert!(captured.tool_params.is_empty());
    }
    let rows = journal(&db, session);
    let maintenance = rows.iter().find(|row| row.kind == "run.started" && row.data["purpose"] == "compaction_only").unwrap().run.clone();
    let maintenance_rows: Vec<_> = rows.into_iter().filter(|row| row.run == maintenance).collect();
    assert!(maintenance_rows.iter().all(|row| row.kind != "input.received"
        || row.data["compaction_intent"] == true && row.data.get("into_model_input").is_none()));
    let resolved = once(&maintenance_rows, "tools.resolved");
    assert_eq!(resolved.data["sources"][0]["status"], "ok");
    let compacted = once(&maintenance_rows, "context.compaction");
    assert_eq!(compacted.data["usage"]["prompt_tokens"], 41);
    assert_eq!(once(&maintenance_rows, "run.ended").data["stop_reason"]["kind"], "compaction_done");
    assert!(maintenance_rows.iter().all(|row| !matches!(row.kind.as_str(), "step.started" | "model.call" | "tool.dispatched")));
    engine.stop().await;
}

#[tokio::test]
async fn submit_rejects_invalid_mcp_config_before_admission() {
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
    let registration = engine.post("/v1/products", None, json!({"name":"MCP timeout fixture","product_id":PRODUCT})).await;
    let token = jwt(registration["private_key_pem"].as_str().unwrap());
    let session = engine.post("/sessions/create", Some(&token), json!({"request_id":"mcp-timeout-fixture"})).await;
    let session = session["session_id"].as_str().unwrap();

    let http = json!({"name":"fixture","transport":"http","url":"http://127.0.0.1:1/mcp","tools":[]});
    let mut invalid = Vec::new();
    for (label, timeouts) in [
        ("wrong-shape", json!(30)),
        ("unknown-stage", json!({"request_s":1})),
        ("zero", json!({"initialize_s":0})),
        ("negative", json!({"list_tools_s":-1})),
        ("string", json!({"call_tool_s":"30"})),
        ("null", json!({"call_tool_s":null})),
    ] {
        let mut source = http.clone();
        source["timeouts"] = timeouts;
        invalid.push((label, source));
    }
    let mut mixed = http.clone();
    mixed["timeouts"] = json!({});
    mixed["timeout_s"] = json!(30);
    invalid.push(("mixed", mixed));
    let mut out_of_range = http.clone();
    out_of_range["timeout_s"] = json!(301);
    invalid.push(("legacy-out-of-range", out_of_range));
    invalid.push(("stdio-legacy", json!({
        "name":"fixture","transport":"stdio","command":["fixture"],"timeout_s":30
    })));

    let submit = |field: &str, request_id: &str, sources: &[Value]| {
        let mut request = json!({
            "session_id":session,"request_id":request_id,"input":{"kind":"config_update"}
        });
        request[field] = if field == "config" {
            json!({
                "agent":{"name":"fixture","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":"http://127.0.0.1:1/v1"}],
                "permission":{"preset":"workspace_default"},"mcps":sources
            })
        } else {
            json!({"mcps":sources})
        };
        request
    };
    let stdio = json!({"name":"fixture","transport":"stdio","command":["fixture"]});
    let search = json!({"name":"search","inputSchema":{"type":"object"}});
    let mut repeated_tool = stdio.clone();
    repeated_tool["tools"] = json!([search, {"name":"search","description":"other definition","inputSchema":{"type":"object"}}]);
    let wire_collision = [
        json!({"name":"docs","transport":"http","url":"http://127.0.0.1:1/mcp",
            "tools":[{"name":"search.page","inputSchema":{"type":"object"}}]}),
        json!({"name":"docs__search","transport":"stdio","command":["fixture"],
            "tools":[{"name":"page","inputSchema":{"type":"object"}}]}),
    ];
    for field in ["config", "config_patch"] {
        for (label, source) in &invalid {
            let request = submit(field, &format!("{field}-{label}"), std::slice::from_ref(source));
            let (status, response) = engine.post_with_status("/sessions/inputs/submit", Some(&token), request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{field} {label}");
            assert_eq!(response["error"]["code"], "INVALID_CONFIG", "{field} {label}");
        }
        for (label, sources, path) in [
            ("duplicate-source", vec![http.clone(), stdio.clone()], "mcps[1].name"),
            ("duplicate-tool", vec![repeated_tool.clone()], "mcps[0].tools[1].name"),
        ] {
            let request = submit(field, &format!("{field}-{label}"), &sources);
            let (status, response) = engine.post_with_status("/sessions/inputs/submit", Some(&token), request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{field} {label}");
            assert_eq!(response["error"]["code"], "INVALID_CONFIG", "{field} {label}");
            assert!(response["error"]["message"].as_str().unwrap().starts_with(path), "{field} {label}");
        }
        let request = submit(field, &format!("{field}-model-name-collision"), &wire_collision);
        let (status, response) = engine.post_with_status("/sessions/inputs/submit", Some(&token), request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field} model name collision");
        assert_eq!(response["error"]["code"], "INVALID_CONFIG");
        let message = response["error"]["message"].as_str().unwrap();
        assert!(message.contains("docs.search.page"), "{message}");
        assert!(message.contains("docs__search.page"), "{message}");
    }
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let admitted: i64 = db.query_row("SELECT count(*) FROM inbox WHERE session_id=?1", [session], |row| row.get(0)).unwrap();
    assert_eq!(admitted, 0);
    assert!(journal(&db, session).iter().all(|row| row.kind == "session.created"));

    let mut phased = http.clone();
    phased["timeouts"] = json!({"initialize_s":0.5,"call_tool_s":301});
    let mut legacy = http.clone();
    legacy["timeout_s"] = json!(300);
    for (field, request_id, source) in [("config", "phased", phased), ("config_patch", "legacy", legacy), ("config_patch", "stdio-phased", json!({
        "name":"fixture","transport":"stdio","command":["fixture"],"timeouts":{"list_tools_s":1}
    }))] {
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), submit(field, request_id, &[source])).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":request_id}));
    }
    let mut first_source = http;
    first_source["tools"] = json!([search, {"name":"Search","inputSchema":{"type":"object"}}]);
    let mut second_source = stdio;
    second_source["name"] = json!("Fixture");
    second_source["tools"] = json!([search]);
    let request = submit("config_patch", "distinct-names", &[first_source, second_source]);
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), request).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"distinct-names"}));
    engine.stop().await;
}

// @scenario sdk-block-answer-edges@6aa9afb563a490db
#[tokio::test]
// @scenario device-boundary@a5e7fa9d1f05f0b0
// @scenario inventory-conflicts@88465aaefc5d1efd
async fn declared_product_tool_parks_and_resumes_a_single_run_after_restart() {
    product_tool_parks_and_resumes_after_restart("", Some("anywhere-v2")).await;
}

// @scenario mcp-anywhere-outcome@0b4c4bebdf242e07
#[tokio::test]
async fn anywhere_result_parks_and_resumes_a_single_run_after_restart() {
    product_tool_parks_and_resumes_after_restart("?anywhere-suspended", None).await;
}

async fn product_tool_parks_and_resumes_after_restart(query: &str, protocol: Option<&str>) {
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
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"make-fixture"})).await;
    let session = session["session_id"].as_str().unwrap();
    let (opening, mut stream) = engine.observe(&token, session).await;
    let mut sse_buffer = Vec::new();
    assert_eq!(opening["pending_blocks"], json!([]));
    let initial = json!({
        "session_id":session,"request_id":"fixture-request",
        "input":{"kind":"message","text":"Select a fixture value."},
        "config":{"agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{}/v1",fixture.origin),"max_retries":0}],
            "permission":{"preset":"full_ask","name":"Fixture permission"},
            "mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp{query}",fixture.origin),
                "headers":{"Authorization":seal(public_key, &fixture.credential)},
                "meta":{"fixture_label":seal(public_key,"sealed fixture label"),"session_id":"not-a-session","state":"not-a-state","permission":{"presence":"unattended"}}}]},
    });
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), initial.clone()).await;
    assert_eq!(admitted, json!({"status":"accepted","request_id":"fixture-request"}));
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let parked = timeout(LIMIT, async {
        loop {
            let rows = journal(&db, session);
            let leased = db.query_row("SELECT EXISTS (SELECT 1 FROM lease WHERE session_id=?1)", [session], |row| row.get::<_, bool>(0)).unwrap();
            if rows.iter().any(|row| row.kind == "run.ended") {
                let observed = fixture.captures.lock().unwrap();
                let configured = db.query_row("SELECT json_extract(config,'$.mcps[0].name') FROM view_agent WHERE session_id=?1", [session], |row| row.get::<_, String>(0)).unwrap();
                panic!("expected external wait before terminal fact: configured={configured}, HTTP model requests={}, MCP methods={:?}", observed.models.len(), observed.methods);
            }
            if !leased && rows.iter().any(|row| row.kind == "wait.started") { break rows; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("external wait and lease release must persist");
    let resolved = once(&parked, "tools.resolved");
    let declared = &resolved.data["sources"][0];
    assert_eq!(declared["name"], "fixture");
    assert_eq!(declared["status"], "ok");
    assert_eq!(declared["detail"]["protocol"].as_str(), protocol);
    assert_eq!(declared["tools"][0]["title"], "Fixture selection");
    let wait = once(&parked, "wait.started");
    assert_eq!(wait.data["awaiting"], "external_result");
    assert_eq!(wait.data["block"], block());
    let block_id = wait.data["block_id"].as_str().unwrap();
    assert!(block_id.starts_with("b-"));
    assert_eq!(wait.run, once(&parked, "tool.dispatched").run);
    assert!(!parked.iter().any(|item| ["approval.started", "tool.ended"].contains(&item.kind.as_str())));
    let opening = engine.post("/sessions/timeline/read", Some(&token), json!({"session_id":session})).await;
    let pending = &opening["snapshot"]["pending_blocks"][0];
    assert_eq!(pending["block_id"], block_id);
    assert_eq!(pending["block"], block());
    let live = timeout(LIMIT, async {
        loop {
            let (event, data) = read_frame(&mut stream, &mut sse_buffer).await;
            if event == "update" && data["snapshot"]["pending_blocks"][0]["block_id"] == block_id {
                break data;
            }
        }
    }).await.expect("the observation stream must publish the pending block");
    assert_eq!(live["snapshot"]["pending_blocks"][0]["block"], block());
    assert!(!live.to_string().contains(fixture.credential.as_str()));
    assert!(!live.to_string().contains("sealed fixture label"));
    drop(stream);
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(observed.methods, ["initialize", "notifications/initialized", "tools/list", "tools/call"]);
        let params = &observed.tool_params[0];
        assert_eq!(params["name"], TOOL);
        assert_eq!(params["arguments"], json!({"subject":"alpha"}));
        let mut expected_meta = json!({"session_id":session,"agent_id":"m","run_id":wait.run,"call_id":CALL,
            "role":"main","permission":{"preset":"full_ask","name":"Fixture permission","presence":"attended","attitude":"cautious"},
            "workspace":null,"fixture_label":"sealed fixture label"});
        if protocol.is_some() {
            expected_meta["state"] = Value::Null;
        }
        assert_eq!(params["_meta"], expected_meta);
        let declaration = observed.models[0]["tools"].as_array().unwrap().iter().find(|tool| tool["name"] == MODEL_TOOL).unwrap();
        assert_eq!(declaration["parameters"], schema());
    }

    engine.stop().await;
    let engine = EngineProcess::start(directory.path(), &master).await;
    const RESPOND: &str = "/sessions/blocks/respond";
    let settle = |block_id, outcome, content| json!({
        "session_id":session,"block_id":block_id,
        "response":{"kind":"tool_result","outcome":outcome,"content":content},
    });
    let parked_row_count = journal(&db, session).len();
    let (status, missing) = engine.post_with_status(RESPOND, Some(&token),
        settle("b-nonexistent", "resolved", "unknown block answer")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(missing["error"]["code"], "BLOCK_NOT_FOUND");
    assert_eq!(journal(&db, session).len(), parked_row_count);

    let (status, invalid) = engine.post_with_status(RESPOND, Some(&token),
        settle(block_id, "approved", "invalid outcome answer")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(invalid["error"]["code"], "INVALID_ARGUMENT");
    assert_eq!(journal(&db, session).len(), parked_row_count);

    let mut reply = settle(block_id, "resolved", ANSWER);
    if protocol.is_some() {
        reply["config"] = json!({});
        let (status, invalid) = engine.post_with_status(RESPOND, Some(&token), reply.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid["error"]["code"], "INVALID_CONFIG");
        assert_eq!(journal(&db, session).len(), parked_row_count);
        reply["config"] = initial["config"].clone();
        // A restarted engine advertises a fresh transport key.
        let transport = engine.http.get(format!("{}/v1/transport-key", engine.origin))
            .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
        let key = transport["public_key_pem"].as_str().unwrap();
        reply["config"]["mcps"][0]["headers"]["Authorization"] = seal(key, &fixture.credential);
        reply["config"]["mcps"][0]["meta"]["fixture_label"] = seal(key, "sealed fixture label");
        reply["config"]["models"][0]["name"] = json!("fixture-next");
    } else {
        reply["config_patch"] = json!({"model_output_redaction":["unused-term"]});
    }
    let accepted = engine.post(RESPOND, Some(&token), reply.clone()).await;
    assert_eq!(accepted, json!({"status":"recorded","block_id":block_id}));
    let (status, duplicate) = engine.post_with_status(RESPOND, Some(&token),
        reply).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(duplicate["error"]["code"], "BLOCK_NOT_FOUND");
    let ended = timeout(LIMIT, async {
        loop {
            let rows = journal(&db, session);
            if rows.iter().any(|row| row.kind == "run.ended") { break rows; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the original Run must finish");
    assert_eq!(once(&ended, "run.started").run, wait.run);
    assert_eq!(once(&ended, "run.ended").run, wait.run);
    assert_eq!(once(&ended, "run.ended").data["outcome"], "completed");
    let answer = once(&ended, "wait.ended");
    assert_eq!(answer.data["block_id"], block_id);
    assert_eq!(answer.data["outcome"], "resolved");
    assert_eq!(answer.run, wait.run);
    assert_eq!(answer.step, wait.step);
    let tool = once(&ended, "tool.ended");
    assert_eq!(tool.run, wait.run);
    assert_eq!(wait.step, Some(1));
    assert_eq!(tool.step, wait.step);
    assert_eq!(tool.data["call_id"], CALL);
    assert_eq!(tool.data["message"]["content"], ANSWER);
    once(&ended, "tools.resolved");
    let inputs: Vec<_> = ended.iter().filter(|row| row.kind == "input.received").collect();
    assert_eq!(inputs.len(), if protocol.is_some() { 4 } else { 3 });
    if protocol.is_some() {
        assert_eq!(inputs[3].data["source"], "environment");
        assert_eq!(inputs[3].data["messages"][0]["kind"], "model_switch");
    }
    assert_eq!(inputs[2].data["input"]["kind"], "config_update");
    assert!(tool.seq < inputs[2].seq);
    assert!(inputs[2].seq < ended.iter().find(|row| row.kind == "step.started" && row.step == Some(2)).unwrap().seq);
    assert_eq!(inputs[0].data["kind"], "user_message");
    assert_eq!(inputs[1].data["source"], "environment");
    assert_eq!(inputs[1].data["kind"], "system_notice");
    assert_eq!(inputs[1].run, wait.run);
    let environment_kinds: Vec<_> = inputs[1].data["messages"].as_array().unwrap().iter()
        .map(|message| message["kind"].as_str().unwrap()).collect();
    assert_eq!(environment_kinds, ["model_init", "permission_init", "workspace_init"]);
    {
        let observed = fixture.captures.lock().unwrap();
        assert_eq!(observed.tool_params.len(), 1);
        assert_eq!(observed.methods.iter().filter(|method| method.as_str() == "tools/list").count(), 1);
        assert_eq!(observed.models.len(), 2);
        let model = &observed.models[1];
        if protocol.is_some() { assert_eq!(model["model"], "fixture-next"); }
        assert!(model["tools"].as_array().unwrap().iter().any(|tool| tool["name"] == MODEL_TOOL));
        let output = model["input"].as_array().unwrap().iter()
            .find(|entry| entry["type"] == "function_call_output" && entry["call_id"] == CALL)
            .expect("original tool call output reaches the model");
        assert_eq!(output["output"].as_str().unwrap().split_once('>').unwrap().1, format!("{ANSWER}</tool-result>"));
    }
    let archive_request = json!({"session_id":session, "request_id":"archive-mcp-manifest"});
    assert_eq!(engine.post("/sessions/archive", Some(&token), archive_request).await["status"], "archived");
    assert_eq!(engine.post("/sessions/restore", Some(&token), json!({
        "session_id":session, "request_id":"restore-mcp-manifest",
    })).await["status"], "restored");
    let restored = journal(&db, session);
    assert_eq!(once(&restored, "tools.resolved").data, resolved.data);
    assert_eq!(once(&restored, "tool.ended").data["message"]["content"], ANSWER);
    engine.stop().await;
}

// @scenario mcp-anywhere-outcome@0b4c4bebdf242e07
#[tokio::test]
async fn permission_denial_timeout_source_failure_and_unknown_protocol_do_not_park() {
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
    let registered = engine.post("/v1/products", None, json!({"name":"HTTP MCP fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    for (mode, expected, actual_calls) in [
        ("deny", Some(("denied", "A permission rule denies this operation.")), 0),
        ("stall", Some(("failed", "mcp_timeout")), 1),
        ("plain", Some(("completed", "")), 1),
        ("anywhere-unknown", Some(("failed", "mcp_invalid_result")), 1),
        ("anywhere-invalid", Some(("failed", "mcp_invalid_result")), 1),
        ("unattended", Some(("failed", "The fixture is unattended.")), 1),
        ("bad-list", None, 0),
    ] {
        let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":mode})).await;
        let session = session["session_id"].as_str().unwrap();
        let prior_calls = fixture.captures.lock().unwrap().tool_params.len();
        let permission = match mode {
            "deny" => json!({"preset":"full_ask","rules":[{"tools":"fixture.choose_fixture_value","decision":"deny","reason":"test policy"}]}),
            "unattended" => json!({"preset":"full_auto"}),
            _ => json!({"preset":"full_ask"}),
        };
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":"fixture-request",
            "input":{"kind":"message","text":"Select a fixture value."},
            "config":{"agent":{"name":"m","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("{}/v1",fixture.origin),"max_retries":0}],
                "permission":permission,"mcps":[{"name":"fixture","transport":"http","url":format!("{}/mcp?{mode}",fixture.origin),
                    "timeout_s":0.25,"headers":{"Authorization":seal(public_key, &fixture.credential)}}]},
        })).await;
        assert_eq!(admitted, json!({"status":"accepted","request_id":"fixture-request"}), "{mode}");
        let ended = timeout(LIMIT, async {
            loop {
                let rows = journal(&db, session);
                assert!(!rows.iter().any(|row| row.kind == "wait.started"), "{mode} must never park");
                if rows.iter().any(|row| row.kind == "run.ended") { break rows; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("{mode} must reach a durable terminal result"));
        assert_eq!(once(&ended, "run.ended").data["outcome"], "completed", "{mode}");
        let source = &once(&ended, "tools.resolved").data["sources"][0];
        assert_eq!(source["status"], if mode == "bad-list" { "failed" } else { "ok" }, "{mode}");
        if let Some((outcome, text)) = expected {
            let tool = once(&ended, "tool.ended");
            assert_eq!(tool.data["outcome"], outcome, "{mode}");
            assert_eq!(tool.data["message"]["content"], text, "{mode}");
        } else {
            assert_eq!(source["reason"], "mcp_unreachable");
            assert!(!ended.iter().any(|row| row.kind == "tool.ended"));
        }
        assert_eq!(fixture.captures.lock().unwrap().tool_params.len(), prior_calls + actual_calls, "{mode}");
        assert_eq!(ended.iter().filter(|row| row.kind == "tool.dispatched").count(), actual_calls, "{mode}");
    }
    engine.stop().await;
}

#[tokio::test]
async fn unknown_input_version_isolates_one_tool_in_discovered_and_declared_catalogues() {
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
    let registered = engine.post("/v1/products", None, json!({"name":"MCP version fixture","product_id":PRODUCT})).await;
    let token = jwt(registered["private_key_pem"].as_str().unwrap());
    let public_key = registered["transport_public_key_pem"].as_str().unwrap();
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    for case in ["discovered", "declared"] {
        let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":case})).await;
        let session = session["session_id"].as_str().unwrap();
        let mut source = json!({"name":"fixture","transport":"http","url":format!("{}/mcp?input-version", fixture.origin),
            "headers":{"Authorization":seal(public_key, &fixture.credential)}});
        if case == "declared" {
            source["tools"] = input_version_tools(json!({
                "name":TOOL,"inputSchema":schema(),"annotations":{"readOnlyHint":true},
            }));
        }
        let (model_start, call_start) = {
            let captured = fixture.captures.lock().unwrap();
            (captured.models.len(), captured.tool_params.len())
        };
        let admitted = engine.post("/sessions/inputs/submit", Some(&token), json!({
            "session_id":session,"request_id":"run","input":{"kind":"message","text":"Read available tools."},
            "config":{"agent":{"name":"m","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("{}/v1?input-version",fixture.origin),"max_retries":0}],
                "permission":{"preset":"readonly"},"mcps":[source]},
        })).await;
        assert_eq!(admitted["status"], "accepted", "{case}");
        let rows = timeout(LIMIT, async {
            loop {
                let rows = journal(&db, session);
                if rows.iter().any(|row| row.kind == "run.ended") { break rows; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
        let captured = fixture.captures.lock().unwrap();
        let tools = captured.models[model_start]["tools"].as_array().unwrap();
        assert!(tools.iter().any(|tool| tool["name"] == MODEL_TOOL), "{case}");
        assert!(tools.iter().all(|tool| tool["name"] != UNKNOWN_INPUT_TOOL), "{case}");
        let requests = &captured.tool_params[call_start..];
        let mut names: Vec<_> = requests.iter().map(|request| request["name"].as_str().unwrap()).collect();
        names.sort_unstable();
        assert_eq!(names, [TOOL, "paired__tool"], "{case}");
        let failure = rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == UNKNOWN_INPUT_CALL).unwrap();
        assert!(failure.data["message"]["content"].as_str().unwrap().contains("Unsupported Anywhere MCP input protocol"));
        assert!(!rows.iter().any(|row| row.kind == "tool.dispatched" && row.data["call_id"] == UNKNOWN_INPUT_CALL));
    }
    engine.stop().await;
}

#[tokio::test]
async fn anywhere_input_projects_declared_context_without_forged_metadata_or_legacy_state() {
    run_input_projection(INPUT_PROJECTION_MODE, false).await;
}

#[tokio::test]
async fn anywhere_input_projects_the_active_workspace() {
    run_input_projection(INPUT_PROJECTION_MODE, true).await;
}

#[tokio::test]
async fn anywhere_input_reads_only_requested_fields_from_committed_anywhere_state() {
    run_input_projection(STATE_PROJECTION_MODE, false).await;
}

async fn run_input_projection(mode: &str, with_workspace: bool) {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    let database = directory.path().join("engine.db");
    fs::write(directory.path().join("engine.json"), json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,
            "local_devices":if with_workspace { "allow" } else { "deny" },
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${MCP_FIXTURE_MASTER}"}]}},
        "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
        "auth":{"allow_product_registration":true},
    }).to_string()).unwrap();
    let engine = EngineProcess::start(directory.path(), &master).await;
    let registration = engine.post("/v1/products", None, json!({"name":"MCP projection fixture","product_id":PRODUCT})).await;
    let token = jwt(registration["private_key_pem"].as_str().unwrap());
    let public_key = registration["transport_public_key_pem"].as_str().unwrap();
    let session = engine.post("/sessions/create", Some(&token), json!({"main_agent_id":"m","request_id":"projection"})).await;
    let session = session["session_id"].as_str().unwrap();
    let mut request = json!({
        "session_id":session,"request_id":"run","input":{"kind":"message","text":"Write and read the fixture value."},
        "config":{"agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("{}/v1?{mode}",fixture.origin),"max_retries":0}],
            "permission":{"preset":"readonly"},"mcps":[{"name":"fixture","transport":"http",
                "url":format!("{}/mcp?{mode}",fixture.origin),
                "headers":{"Authorization":seal(public_key, &fixture.credential)},
                "meta":{"anywhere/input":{"protocol":"anywhere-v1","context":{"session_id":"forged"}}}}]},
    });
    let root = directory.path().join("workspace");
    if with_workspace {
        fs::create_dir(&root).unwrap();
        request["config"]["devices"] = json!({"list":[{"id":"fixture-device","type":"local","root":root}]});
        request["config"]["workspaces"] = json!({"active":"fixtures",
            "list":[{"id":"fixtures","path":root,"device":"fixture-device"}]});
    }
    let admitted = engine.post("/sessions/inputs/submit", Some(&token), request).await;
    assert_eq!(admitted["status"], "accepted");
    let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let rows = timeout(LIMIT, async {
        loop {
            let rows = journal(&db, session);
            if rows.iter().any(|row| row.kind == "run.ended") { break rows; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(once(&rows, "run.ended").data["outcome"], "completed");
    let written = rows.iter().find(|row| row.kind == "tool.ended" && row.data["call_id"] == CALL).unwrap();
    assert_eq!(written.data["outcome"], "completed");
    let mut expected = json!({"protocol":"anywhere-v1","context":{"session_id":session,"call_id":"read-fixture"}});
    if with_workspace {
        expected["context"]["workspace_id"] = json!("fixtures");
        expected["context"]["workspace_device"] = json!("fixture-device");
        expected["context"]["workspace_cwd"] = json!(root);
    }
    if mode == STATE_PROJECTION_MODE {
        expected["state"] = json!({"fixture.choose_fixture_value":{"cursor":null}});
        let position = |kind: &str, call: &str| rows.iter().position(|row| {
            row.kind == kind && row.data["call_id"] == call
        }).unwrap();
        let written = position("tool.ended", CALL);
        assert!(position("tool.dispatched", "independent-fixture") < written);
        assert!(written < position("tool.dispatched", "read-fixture"));
    } else {
        assert_eq!(written.data["tool_state_update"], json!({"fixture.choose_fixture_value":{"cursor":"legacy-only"}}));
    }
    {
        let captured = fixture.captures.lock().unwrap();
        assert_eq!(captured.tool_params.len(), if mode == STATE_PROJECTION_MODE { 3 } else { 2 });
        let find = |name: &str| captured.tool_params.iter().find(|params| params["name"] == name).unwrap();
        let writer = find(TOOL);
        let reader = find(INPUT_READER);
        assert_eq!(reader["_meta"]["anywhere/input"], expected);
        assert!(writer["_meta"].get("anywhere/input").is_none());
    }
    engine.stop().await;
}
