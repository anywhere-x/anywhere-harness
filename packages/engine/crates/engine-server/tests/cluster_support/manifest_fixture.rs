//! Synthetic model + Streamable HTTP MCP fixture for the SV-15 cluster contract.
//!
//! One in-process hyper listener serves both the model endpoint (`/v1/responses`)
//! and the MCP endpoint (`/mcp`). Sandboxed Engine nodes reach it over the host's
//! loopback interface, exactly like the Node Mock of `cluster_process.rs`.
//! Nothing here talks to a real provider. Replies are scripted by model and turn.

use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use rand::rngs::OsRng;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{Oaep, RsaPublicKey, pkcs8::DecodePublicKey};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{net::TcpListener, sync::Semaphore, task::JoinHandle};

/// Tool name as the fixture's `tools/list` declares it (unprefixed).
pub(super) const TOOL: &str = "choose_fixture_value";
/// Tool name as the Engine prefixes it for the model: `<source>__<tool>`.
pub(super) const MODEL_TOOL: &str = "fixture__choose_fixture_value";
pub(super) const CALL: &str = "fixture-call";
pub(super) const UPDATED_CALL: &str = "updated-fixture-call";
pub(super) const VERSION: &str = "2025-06-18";
pub(super) const ANSWER: &str = "  fixture selection ✓  ";
pub(super) const CHILD_MODEL: &str = "manifest-child";
pub(super) const CHILD_CALL: &str = "manifest-dispatch-child";
pub(super) const CHILD_RESULT: &str = "The background review is complete";
pub(super) const CHILD_WAIT: &str = "manifest-child-wait";

const LIMIT: Duration = Duration::from_secs(30);

pub(super) fn schema() -> Value {
    json!({"type":"object","properties":{"subject":{"type":"string"}},"required":["subject"],"additionalProperties":false})
}

pub(super) fn updated_schema() -> Value {
    json!({"type":"object","properties":{"updated":{"type":"integer"}},"required":["updated"],"additionalProperties":false})
}

pub(super) fn block() -> Value {
    json!({"kind":"fixture_selection","payload":{"nested":{"options":[1,2]}}})
}

/// Everything the fixture observed, across every Engine node that talked to it.
#[derive(Default)]
pub(super) struct Captures {
    /// MCP JSON-RPC method names, in arrival order.
    pub(super) methods: Vec<String>,
    /// `tools/call` `params` per call, in arrival order.
    pub(super) tool_params: Vec<Value>,
    /// Model request bodies, in arrival order. A resumed Run sends another one.
    pub(super) models: Vec<Value>,
    pub(super) children: Vec<Value>,
}

pub(super) struct Fixture {
    address: std::net::SocketAddr,
    credential: String,
    captures: Arc<Mutex<Captures>>,
    /// Gates model replies after the first turn so the test can assert between
    /// the takeover and the resumed request.
    turns: Arc<Semaphore>,
    child_replies: Arc<Semaphore>,
    listener: JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl Fixture {
    pub(super) async fn start(call_updated_tool: bool, dispatch_child: bool) -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let credential = format!("Bearer fixture-{:032x}", rand::random::<u128>());
        let captures = Arc::new(Mutex::new(Captures::default()));
        let turns = Arc::new(Semaphore::new(0));
        let child_replies = Arc::new(Semaphore::new(0));
        let listener = tokio::spawn({
            let captures = Arc::clone(&captures);
            let turns = Arc::clone(&turns);
            let child_replies = Arc::clone(&child_replies);
            let credential = credential.clone();
            async move {
                while let Ok((stream, _)) = socket.accept().await {
                    let captures = Arc::clone(&captures);
                    let turns = Arc::clone(&turns);
                    let child_replies = Arc::clone(&child_replies);
                    let credential = credential.clone();
                    tokio::spawn(async move {
                        let _ = http1::Builder::new()
                            .serve_connection(
                                TokioIo::new(stream),
                                service_fn(move |request| {
                                    reply(request, Arc::clone(&captures), credential.clone(), Arc::clone(&turns),
                                        Arc::clone(&child_replies), call_updated_tool, dispatch_child)
                                }),
                            )
                            .await;
                    });
                }
            }
        });
        Self {
            address,            credential,
            captures,
            turns,
            child_replies,
            listener,
        }
    }

    /// `base_url` for the model section of a message config.
    pub(super) fn model_url(&self) -> String {
        format!("http://{}/v1", self.address)
    }

    /// `url` for an `http` MCP source in a message config.
    pub(super) fn mcp_url(&self) -> String {
        format!("http://{}/mcp", self.address)
    }

    /// Seal the fixture credential for the Engine's transport public key.
    pub(super) fn sealed_authorization(&self, transport_key: &str) -> Value {
        seal(transport_key, &self.credential)
    }

    pub(super) fn with<T>(&self, read: impl FnOnce(&Captures) -> T) -> T {
        read(&self.captures.lock().unwrap())
    }

    /// Let the next model turn (after the first) complete.
    pub(super) fn release_turn(&self) {
        self.turns.add_permits(1);
    }

    pub(super) fn release_child(&self) {
        self.child_replies.add_permits(1);
    }

    /// The captured model request at `turn` (1-based), waiting for it to arrive.
    /// Polls on a deadline rather than sleeping a fixed time: the arrival of the
    /// request is the event, not the passage of time.
    pub(super) async fn model_request(&self, turn: usize) -> Value {
        let deadline = tokio::time::Instant::now() + LIMIT;
        loop {
            let arrived = self
                .captures
                .lock()
                .unwrap()
                .models
                .get(turn - 1)
                .cloned();
            if let Some(request) = arrived {
                return request;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "model request {turn} did not arrive"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub(super) fn discoveries(&self) -> usize {
        self.with(|observed| {
            observed
                .methods
                .iter()
                .filter(|method| method.as_str() == "tools/list")
                .count()
        })
    }
}

async fn reply(
    request: Request<Incoming>,
    captures: Arc<Mutex<Captures>>,
    credential: String,
    turns: Arc<Semaphore>,
    child_replies: Arc<Semaphore>,
    call_updated_tool: bool,
    dispatch_child: bool,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (parts, incoming) = request.into_parts();
    let mcp = parts.uri.path() == "/mcp";
    if mcp {
        let authorized = parts
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            == Some(credential.as_str());
        if !authorized {
            return Ok(response(StatusCode::UNAUTHORIZED, "application/json", "{}"));
        }
        if parts.method == hyper::Method::DELETE {
            return Ok(response(StatusCode::METHOD_NOT_ALLOWED, "application/json", ""));
        }
    }
    let body: Value =
        serde_json::from_slice(&incoming.collect().await.unwrap().to_bytes()).unwrap();
    if mcp {
        return Ok(mcp_reply(body, captures).await);
    }
    assert_eq!(parts.uri.path(), "/v1/responses", "fixture model route");
    if body["model"] == CHILD_MODEL {
        assert!(dispatch_child);
        captures.lock().unwrap().children.push(body);
        tokio::time::timeout(LIMIT, child_replies.acquire()).await
            .expect("the test did not release the child response").unwrap().forget();
        return Ok(model_response(event("response.output_text.delta", json!({"delta":CHILD_RESULT}))));
    }
    model_reply(body, captures, turns, call_updated_tool, dispatch_child).await
}

fn model_turn(captures: &Arc<Mutex<Captures>>, body: Value) -> usize {
    let mut observed = captures.lock().unwrap();
    observed.models.push(body);
    observed.models.len()
}

async fn model_reply(
    body: Value,
    captures: Arc<Mutex<Captures>>,
    turns: Arc<Semaphore>,
    call_updated_tool: bool,
    dispatch_child: bool,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let turn = model_turn(&captures, body);
    if turn > 1 {
        // Coordinate the resumed request against the test's assertions. A permit
        // is only added after the test has read the takeover's durable state.
        tokio::time::timeout(LIMIT, turns.acquire())
            .await
            .expect("the test did not release model turn {turn}")
            .unwrap()
            .forget();
    }
    let output = match turn {
        1 => event(
            "response.output_item.done",
            json!({"output_index":0,"item":{"type":"function_call","call_id":CALL,
                "name":MODEL_TOOL,"arguments":"{\"subject\":\"alpha\"}"}}),
        ),
        2 if call_updated_tool => event(
            "response.output_item.done",
            json!({"output_index":0,"item":{"type":"function_call","call_id":UPDATED_CALL,
                "name":MODEL_TOOL,"arguments":"{\"updated\":42}"}}),
        ),
        2 if dispatch_child => event(
            "response.output_item.done",
            json!({"output_index":0,"item":{"type":"function_call","call_id":CHILD_CALL,
                "name":"DispatchSubagent","arguments":json!({
                    "template":"review","task":"Review the completed selection",
                }).to_string()}}),
        ),
        3 if dispatch_child => event(
            "response.output_item.done",
            json!({"output_index":0,"item":{"type":"function_call","call_id":CHILD_WAIT,
                "name":"WaitMailbox","arguments":"{\"wait_for\":\"Await review\",\"timeout_ms\":15000}"}}),
        ),
        2 | 3 | 4 => event("response.output_text.delta", json!({"delta":"Fixture finished"})),
        _ => panic!("unexpected model turn {turn}"),
    };
    Ok(model_response(output))
}

fn model_response(output: String) -> Response<Full<Bytes>> {
    response(
        StatusCode::OK,
        "text/event-stream",
        output
            + &event(
                "response.completed",
                json!({"response":{"status":"completed"}}),
            ),
    )
}

async fn mcp_reply(body: Value, captures: Arc<Mutex<Captures>>) -> Response<Full<Bytes>> {
    let method = body["method"].as_str().expect("fixture RPC method").to_owned();
    let result = {
        let mut observed = captures.lock().unwrap();
        observed.methods.push(method.clone());
        match method.as_str() {
            "notifications/cancelled" => return response(StatusCode::ACCEPTED, "application/json", ""),
            "initialize" => json!({
                "protocolVersion":VERSION,"capabilities":{"tools":{}},
                "serverInfo":{"name":"fixture","version":"1"}
            }),
            "notifications/initialized" => {
                return response(StatusCode::ACCEPTED, "application/json", "")
            }
            "tools/list" => json!({"tools":[{
                "name":TOOL,"title":"Fixture selection","description":"Get a fixture selection",
                "inputSchema":schema(),"annotations":{"readOnlyHint":true,"x-fixture-private":"adapter only"}
            }],"_meta":{"protocol":"anywhere-v2"}}),
            "tools/call" => {
                observed.tool_params.push(body["params"].clone());
                json!({"content":[],"_meta":{"outcome":"suspended","block":block()}})
            }
            other => panic!("unexpected fixture RPC method {other}"),
        }
    };
    let envelope = json!({"jsonrpc":"2.0","id":body["id"],"result":result});
    // `tools/list` is answered as a single SSE frame, the rest as plain JSON,
    // matching how the SQLite SV-15 fixture exercises the Streamable HTTP client.
    if method == "tools/list" {
        response(
            StatusCode::OK,
            "text/event-stream",
            format!("event: message\r\ndata: {envelope}\r\n\r\n"),
        )
    } else {
        response(StatusCode::OK, "application/json", envelope.to_string())
    }
}

fn response(status: StatusCode, mime: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", mime)
        .body(Full::new(body.into()))
        .unwrap()
}

fn event(kind: &str, mut payload: Value) -> String {
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}

/// Seal `clear` for the Engine's transport public key (`AH2` envelope).
fn seal(transport_key: &str, clear: &str) -> Value {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let key = RsaPublicKey::from_public_key_pem(transport_key).unwrap();
    let magic = b"AH2\0";
    let secret = rand::random::<[u8; 32]>();
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = key
        .encrypt(&mut OsRng, Oaep::new::<Sha256>(), secret.as_slice())
        .unwrap();
    let aead = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, secret.as_slice()).unwrap());
    let mut data = clear.as_bytes().to_vec();
    aead.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(magic),
        &mut data,
    )
    .unwrap();
    let wire = [magic.as_slice(), &wrapped, &nonce, &data].concat();
    json!({"$enc": URL_SAFE_NO_PAD.encode(wire)})
}
