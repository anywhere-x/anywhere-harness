#![cfg(any(windows, target_os = "macos", target_os = "linux"))]
// The Windows lane runs the shared HTTP entry tests; the POSIX-only cases
// still use these same fixtures for symlinks, assets and approval.
#![cfg_attr(windows, allow(dead_code))]
//! Product HTTP Device operations and approval against the packaged Rust HTTP Device.

#[cfg(not(windows))]
#[path = "device_approval_support/public_tls.rs"]
mod public_tls;
#[cfg(not(windows))]
#[path = "device_approval_support/tls.rs"]
mod tls;
#[cfg(not(windows))]
#[path = "device_approval_support/workspace.rs"]
mod workspace;
#[path = "device_approval_support/entry_transport.rs"]
mod entry_transport;
#[cfg(not(windows))]
#[path = "device_approval_support/https_inbox_yield.rs"]
mod https_inbox_yield;
#[cfg(not(windows))]
#[path = "device_approval_support/directory_permissions.rs"]
mod directory_permissions;

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;
#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, symlink};

use std::{
    convert::Infallible,
    fs::{self, OpenOptions},
    io::Write as _,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::{Bytes, Incoming}, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use rand::rngs::OsRng;
use reqwest::{Client, StatusCode};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{
    Oaep, RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePrivateKey, DecodePublicKey},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::Connection;
#[cfg(not(windows))]
use rusqlite::params;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::{Notify, mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

const WAIT: Duration = Duration::from_secs(30);
const PRODUCT: &str = "approval-http-fixture";
const DEVICE_ID: &str = "fixture-file-device";
const DEVICE_REF: &str = "same-config-device";
const CALL: &str = "write-once";
const APPROVED_CONTENT: &str = "approved Unicode content é中";

struct Engine {
    child: Child,
    origin: String,
    client: Client,
    bearer: Zeroizing<String>,
    transport: RsaPublicKey,
    database: Connection,
}

impl Engine {
    async fn start(directory: &Path) -> Self {
        let config = directory.join("engine.json");
        let database = directory.join("engine.db");
        fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${APPROVAL_FIXTURE_MASTER}"}]}},
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear()
            .env("APPROVAL_FIXTURE_MASTER", master.as_str())
            .current_dir(directory)
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let announcement = line(&mut child).await;
        let origin = announcement.trim_end().strip_prefix("Engine started: ").unwrap().to_owned();
        let client = http_client();
        let registration = client.post(format!("{origin}/v1/products"))
            .json(&json!({"name":"Approval fixture","product_id":PRODUCT}))
            .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
        assert_eq!(registration["product_id"], PRODUCT);
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let transport = RsaPublicKey::from_public_key_pem(registration["transport_public_key_pem"].as_str().unwrap()).unwrap();
        let bearer = jwt(private);
        let database = Connection::open(database).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self { child, origin, client, bearer, transport, database }
    }

    async fn post(&self, path: &str, payload: Value) -> Value {
        let result = self.client.post(format!("{}{path}", self.origin))
            .bearer_auth(self.bearer.as_str()).json(&payload).send().await.unwrap();
        let status = result.status();
        let body: Value = result.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "fixture Product POST {path}, request {:?}: {:?}", payload.get("request_id"), body["error"]);
        body
    }

    // The raw status of a POST, for a request that must be refused.
    async fn post_status(&self, path: &str, payload: Value) -> (StatusCode, Value) {
        let result = self.client.post(format!("{}{path}", self.origin))
            .bearer_auth(self.bearer.as_str()).json(&payload).send().await.unwrap();
        let status = result.status();
        let body: Value = result.json().await.unwrap();
        (status, body)
    }

    async fn new_run(&self, request: &str, config: &Value) -> String {
        let session = self.post("/sessions/create", json!({"request_id":request,"main_agent_id":"m"})).await;
        let session = session["session_id"].as_str().unwrap().to_owned();
        let receipt = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"first","input":{"kind":"message","text":"fixture request"},"config":config,
        })).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":"first"}));
        session
    }

    fn journal(&self, session: &str) -> Vec<Fact> {
        self.agent_journal(session, "m")
    }

    fn agent_journal(&self, session: &str, agent: &str) -> Vec<Fact> {
        self.database.prepare_cached(
            "SELECT type, run_id, step, content FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
        ).unwrap().query_map([session, agent], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get::<_, String>(3)?))
        }).unwrap().map(|row| {
            let (kind, run, step, raw) = row.unwrap();
            Fact { kind, run, step, content: serde_json::from_str(&raw).unwrap(), raw }
        }).collect()
    }

    async fn wait_for(&self, session: &str, kind: &str, parked: bool) -> Vec<Fact> {
        timeout(WAIT, async {
            loop {
                let rows = self.journal(session);
                let leased = parked && self.database.query_row(
                    "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = 'm')", [session], |row| row.get::<_, bool>(0),
                ).unwrap();
                if !leased && rows.iter().any(|row| row.kind == kind) {
                    return rows;
                }
                if parked && let Some(result) = rows.iter().find(|row| row.kind == "tool.ended") {
                    panic!(
                        "file call settled before approval: outcome={}, basis={}",
                        result.content["outcome"], result.content["deny_basis"],
                    );
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("fixture did not persist {kind}"))
    }

    async fn respond_to_approval(&self, session: &str, block: &str, decision: &str) -> (StatusCode, Value) {
        let response = self.client.post(format!("{}/sessions/blocks/respond", self.origin))
            .bearer_auth(self.bearer.as_str())
            .json(&json!({
                "session_id": session, "block_id": block,
                "response": {"kind": "approval", "decision": decision},
            })).send().await.unwrap();
        (response.status(), response.json().await.unwrap())
    }

    async fn stop(mut self) {
        self.child.stdin.take().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(WAIT, self.child.wait()).await.unwrap().unwrap().success());
    }
}

struct Fact {
    kind: String,
    run: Option<String>,
    step: Option<i64>,
    content: Value,
    raw: String,
}

fn fact<'a>(rows: &'a [Fact], kind: &str) -> &'a Fact {
    let mut same = rows.iter().filter(|row| row.kind == kind);
    let first = same.next().unwrap_or_else(|| panic!("missing {kind}"));
    assert!(same.next().is_none(), "duplicate {kind}");
    first
}

async fn line(child: &mut Child) -> String {
    let mut value = String::new();
    let count = timeout(WAIT, BufReader::new(child.stdout.take().unwrap()).read_line(&mut value))
        .await.unwrap().unwrap();
    assert!(count != 0, "fixture child exited before publishing its listener");
    value
}

fn jwt(private: RsaPrivateKey) -> Zeroizing<String> {
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
        "product_auth_version":"1","product_key_version":"1",
    }).to_string());
    let input = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(private).sign(input.as_bytes());
    Zeroizing::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes())))
}

fn encrypt(transport: &RsaPublicKey, token: &str) -> Value {
    const MAGIC: &[u8] = b"AH2\0";
    let session_key = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = transport.encrypt(&mut OsRng, Oaep::new::<Sha256>(), session_key.as_slice()).unwrap();
    let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, session_key.as_slice()).unwrap());
    let mut ciphertext = Zeroizing::new(token.as_bytes().to_vec());
    aes.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(MAGIC), &mut *ciphertext).unwrap();
    let mut wire = MAGIC.to_vec();
    wire.extend(wrapped);
    wire.extend(nonce);
    wire.extend(ciphertext.iter());
    json!({"$enc":URL_SAFE_NO_PAD.encode(wire)})
}

struct Device {
    child: Child,
    origin: String,
    runtime: String,
}

impl Device {
    async fn start(root: &Path, credential_digest: &Path) -> Self {
        Self::start_with_profile(root, credential_digest, None).await
    }

    async fn start_with_profile(
        root: &Path,
        credential_digest: &Path,
        profile: Option<&Path>,
    ) -> Self {
        Self::start_named(root, credential_digest, DEVICE_ID, profile).await
    }

    async fn start_named(
        root: &Path,
        credential_digest: &Path,
        device_id: &str,
        profile: Option<&Path>,
    ) -> Self {
        let executable = Path::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .with_file_name(format!("anywhere-device{}", std::env::consts::EXE_SUFFIX));
        let mut command = Command::new(executable);
        command
            .args(["http", "--listen", "127.0.0.1:0", "--device-id", device_id, "--credential-sha256-file"])
            .arg(credential_digest);
        if let Some(profile) = profile {
            command.arg("--run-profile-file").arg(profile);
        }
        let mut child = command
            .env_clear()
            .envs(fixture_environment::system_environment())
            .envs(fixture_environment::profile(root))
            .envs(fixture_environment::temp(root))
            .envs(fixture_environment::path())
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("build the workspace's real anywhere-device binary before running this contract");
        let listening: Value = serde_json::from_str(&line(&mut child).await).unwrap();
        assert_eq!(listening["type"], "listening");
        let origin = format!("http://{}", listening["address"].as_str().unwrap());
        let identity: Value = http_client().get(format!("{origin}/v1/device/identity")).send().await.unwrap()
            .error_for_status().unwrap().json().await.unwrap();
        assert_eq!(identity["device_id"], device_id);
        let runtime = identity["runtime_instance_id"].as_str().unwrap().to_owned();
        Self { child, origin, runtime }
    }

    async fn stop(mut self) {
        self.child.start_kill().unwrap();
        timeout(WAIT, self.child.wait()).await.unwrap().unwrap();
    }
}

#[derive(Default)]
struct Gate {
    arrived: Notify,
    resume: Notify,
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    operation: String,
    authenticated: bool,
    runtime: Option<String>,
}

struct RelayState {
    upstream: Mutex<String>,
    observed: Mutex<Vec<Observation>>,
    clock_gate: Mutex<Option<Arc<Gate>>>,
    write_gate: Mutex<Option<Arc<Gate>>>,
    pack_gate: Mutex<Option<Arc<Gate>>>,
    downloads: Mutex<Option<DownloadDirectory>>,
    sandbox_probe: Mutex<Option<String>>,
    exec_policy: Mutex<Option<Value>>,
    lose_write_receipt: std::sync::atomic::AtomicBool,
    omit_unpack_certainty: std::sync::atomic::AtomicBool,
    unsafe_scan: std::sync::atomic::AtomicBool,
    offline: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
enum DownloadDirectory {
    Available(PathBuf),
    Missing,
}

impl DownloadDirectory {
    fn publish(self, receipt: &mut Value) {
        let directories = receipt["result"]["directories"].as_object_mut().unwrap();
        let status = match self {
            Self::Available(path) => {
                directories.insert("downloads".into(), json!(path));
                "available"
            }
            Self::Missing => {
                directories.remove("downloads");
                "missing"
            }
        };
        receipt["result"]["directory_status"]["downloads"] = json!(status);
    }
}

// Forward to the real Device. Keep only operation/identity metadata in the
// fixture ledger and preserve the Device's actual path and write receipts.
struct Relay {
    origin: String,
    state: Arc<RelayState>,
    task: JoinHandle<()>,
}

impl Relay {
    async fn start(upstream: &Device) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(RelayState {
            upstream: Mutex::new(upstream.origin.clone()),
            observed: Mutex::new(Vec::new()),
            clock_gate: Mutex::new(None),
            write_gate: Mutex::new(None),
            pack_gate: Mutex::new(None),
            downloads: Mutex::new(None),
            sandbox_probe: Mutex::new(None),
            exec_policy: Mutex::new(None),
            lose_write_receipt: std::sync::atomic::AtomicBool::new(false),
            omit_unpack_certainty: std::sync::atomic::AtomicBool::new(false),
            unsafe_scan: std::sync::atomic::AtomicBool::new(false),
            offline: std::sync::atomic::AtomicBool::new(false),
        });
        let client = http_client();
        let task = tokio::spawn({
            let state = state.clone();
            async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let (state, client) = (state.clone(), client.clone());
                    let _ = http1::Builder::new().keep_alive(false).serve_connection(
                        TokioIo::new(socket), service_fn(move |request| forward(request, state.clone(), client.clone())),
                    ).await;
                }
            }
        });
        Self { origin, state, task }
    }

    fn take(&self) -> Vec<Observation> {
        std::mem::take(&mut *self.state.observed.lock().unwrap())
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn forward(request: Request<Incoming>, state: Arc<RelayState>, client: Client) -> Result<Response<Full<Bytes>>, Infallible> {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path();
    let bytes = body.collect().await.unwrap().to_bytes();
    let mut authenticated = parts.headers.contains_key("authorization");
    let (operation, runtime, probe_sandbox) = if path == "/v1/device/identity" {
        assert!(bytes.is_empty());
        ("identity".to_owned(), None, false)
    } else {
        assert_eq!(path, "/v1/device");
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        authenticated |= body.get("authorization").is_some();
        let operation = body["operation"].as_str().unwrap();
        if operation == "exec" {
            *state.exec_policy.lock().unwrap() = body["params"].get("policy").cloned();
        }
        // A chunked-append step (DV-52) is observed as `<operation>:<mode>`, so
        // a test can count the `begin` of one copy and tell it from a one-shot
        // write, while `operation == "file.write"` keeps naming the one-shot form.
        let step = body["params"]["mode"]
            .as_str()
            .map(|mode| format!("{operation}:{mode}"))
            .unwrap_or_else(|| operation.to_owned());
        (
            step,
            body["runtime_instance_id"].as_str().map(str::to_owned),
            operation == "capabilities" && body["params"]["probe_sandbox"] == true,
        )
    };
    let gate = match operation.as_str() {
        "capabilities" if runtime.is_some() => state.clock_gate.lock().unwrap().take(),
        "file.write" => state.write_gate.lock().unwrap().take(),
        // The source is first reached by the `begin` of its snapshot (DV-52).
        "asset.pack" | "asset.pack:begin" => state.pack_gate.lock().unwrap().take(),
        _ => None,
    };
    let unsafe_scan = operation == "capabilities" && state.unsafe_scan.load(std::sync::atomic::Ordering::Acquire);
    let downloads = if operation == "capabilities" {
        state.downloads.lock().unwrap().clone()
    } else {
        None
    };
    let lose_write = operation == "file.write" && state.lose_write_receipt.swap(false, std::sync::atomic::Ordering::AcqRel);
    // The landing is executed but its receipt loses its certainty (DV-14). On
    // the chunked path the landing is the `commit` step: an earlier step losing
    // its certainty would be a different story (an append of unknown outcome).
    let omit_certainty = operation == "asset.unpack:commit"
        && state.omit_unpack_certainty.swap(false, std::sync::atomic::Ordering::AcqRel);
    state.observed.lock().unwrap().push(Observation { operation, authenticated, runtime });
    if state.offline.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(Response::builder().status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Full::new(Bytes::new())).unwrap());
    }
    let origin = state.upstream.lock().unwrap().clone();
    let mut next = client.request(parts.method, format!("{origin}{path}")).body(bytes);
    for field in ["authorization", "content-type", "accept"] {
        if let Some(value) = parts.headers.get(field) {
            next = next.header(field, value);
        }
    }
    let reply = next.send().await.unwrap();
    let status = reply.status();
    let mut reply = reply.bytes().await.unwrap();
    if lose_write {
        return Ok(Response::builder().status(StatusCode::BAD_GATEWAY).body(Full::new(Bytes::new())).unwrap());
    }
    if omit_certainty || unsafe_scan || downloads.is_some() || probe_sandbox {
        let mut receipt: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(receipt["state"], "completed");
        assert_eq!(receipt["result_certainty"], "known");
        if probe_sandbox {
            let mechanism = receipt["result"]["sandbox"].as_str().unwrap();
            *state.sandbox_probe.lock().unwrap() = Some(mechanism.to_owned());
        }
        if omit_certainty {
            receipt.as_object_mut().unwrap().remove("result_certainty");
        }
        if unsafe_scan {
            receipt["result"]["scan_no_follow_symlinks"] = json!(false);
        }
        if let Some(downloads) = downloads {
            downloads.publish(&mut receipt);
        }
        reply = Bytes::from(serde_json::to_vec(&receipt).unwrap());
    }
    if let Some(gate) = gate {
        gate.arrived.notify_one();
        gate.resume.notified().await;
    }
    Ok(Response::builder().status(status).header("content-type", "application/json").body(Full::new(reply)).unwrap())
}

struct Model {
    origin: String,
    turns: mpsc::Receiver<ModelTurn>,
    skill_prompt: Arc<Mutex<Option<String>>>,
    task: JoinHandle<()>,
}

struct ModelTurn {
    request: Value,
    reply: oneshot::Sender<String>,
}

impl Model {
    async fn start() -> Self {
        Self::start_for("apply_patch").await
    }

    async fn start_for(expected_tool: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/v1", listener.local_addr().unwrap());
        let (sender, turns) = mpsc::channel(1);
        let skill_prompt = Arc::new(Mutex::new(None));
        let observed_prompt = skill_prompt.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (sender, observed_prompt) = (sender.clone(), observed_prompt.clone());
                let _ = http1::Builder::new().keep_alive(false).serve_connection(
                    TokioIo::new(socket), service_fn(move |request| {
                        model_exchange(request, sender.clone(), expected_tool, observed_prompt.clone())
                    }),
                ).await;
            }
        });
        Self { origin, turns, skill_prompt, task }
    }

    async fn answer(&mut self, event: &str, data: Value) {
        let turn = timeout(WAIT, self.turns.recv()).await.unwrap().unwrap();
        Self::answer_turn(turn, event, data);
    }

    fn answer_turn(turn: ModelTurn, event: &str, mut data: Value) {
        data["type"] = json!(event);
        turn.reply.send(format!("event: {event}\ndata: {data}\n\nevent: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\"}}}}\n\n")).unwrap();
    }

    async fn write(&mut self) {
        self.answer("response.output_item.done", json!({"output_index":0,"item":{
            "type":"custom_tool_call","call_id":CALL,"name":"apply_patch","input":arguments()["input"],
        }})).await;
    }

    async fn skill(&mut self, id: &str, name: &str, device_id: &str) {
        let turn = timeout(WAIT, self.turns.recv()).await.unwrap().unwrap();
        Self::answer_skill(turn, id, json!({"skill":name,"device_id":device_id}));
    }

    fn answer_skill(turn: ModelTurn, id: &str, arguments: Value) {
        Self::answer_turn(turn, "response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call", "call_id":id, "name":"Skill", "arguments":arguments.to_string(),
        }}));
    }

    async fn finish(&mut self) {
        self.answer("response.output_text.delta", json!({"delta":"Fixture finished"})).await;
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn model_exchange(
    request: Request<Incoming>,
    tx: mpsc::Sender<ModelTurn>,
    expected_tool: &str,
    skill_prompt: Arc<Mutex<Option<String>>>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let body: Value = serde_json::from_slice(&request.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let tool = body["tools"].as_array().unwrap().iter().find(|tool| tool["name"] == expected_tool).unwrap();
    if expected_tool == "Skill" {
        let required = tool["parameters"]["required"].as_array().unwrap();
        assert_eq!(required.len(), 2);
        assert!(required.contains(&json!("skill")) && required.contains(&json!("device_id")));
        for field in ["skill", "device_id"] {
            assert_eq!(tool["parameters"]["properties"][field]["type"], "string");
        }
        assert_eq!(tool["parameters"]["additionalProperties"], false);
        let prompt = body["input"].as_array().unwrap().iter()
            .filter(|item| item["role"] == "system")
            .filter_map(|item| item["content"].as_str())
            .find(|text| text.starts_with("<available-skills "))
            .expect("skill index in the system prompt");
        *skill_prompt.lock().unwrap() = Some(prompt.to_owned());
    }
    let (reply, receive) = oneshot::channel();
    tx.send(ModelTurn { request: body, reply }).await.unwrap();
    Ok(Response::builder().header("content-type", "text/event-stream").body(Full::new(Bytes::from(receive.await.unwrap()))).unwrap())
}

fn http_client() -> Client {
    Client::builder().no_proxy().pool_max_idle_per_host(0).redirect(reqwest::redirect::Policy::none()).timeout(WAIT).build().unwrap()
}

fn arguments() -> Value {
    json!({"input":format!("*** Begin Patch\n*** Update File: alias.txt\n@@\n-original\n+{APPROVED_CONTENT}\n*** End Patch")})
}

#[cfg(not(windows))]
fn config(model: &Model, tls: &tls::LoopbackTls, root: &Path, sealed: &Value) -> Value {
    json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Write"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,"timeout_s":30,"max_retries":0}],
        "devices":{"list":[{"id":DEVICE_REF,"device_id":DEVICE_ID,"type":"http","root":root,
            "base_url":tls.origin,"tls_ca_pem":tls.ca_pem,"token":sealed}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":DEVICE_REF,"path":root}]},
        "permission":{"presence":"attended","attitude":"proceed","description":"Confirm the fixture write",
            "rules":[{"tools":"Write","decision":"ask"}],"paths":{"write":{"allow":["{workspace}"]}}},
    })
}

// @scenario config-load-rejects@cee486e51d7cdfcc
#[tokio::test]
#[cfg(not(windows))]
async fn unknown_builtin_tool_names_are_rejected_before_message_admission() {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::start(directory.path()).await;
    let mut model = Model::start_for("Read").await;
    let created = engine
        .post("/sessions/create", json!({"request_id":"allowlist-fixture","main_agent_id":"m"}))
        .await;
    let session = created["session_id"].as_str().unwrap();
    let counts = || {
        engine.database.query_row(
            "SELECT (SELECT count(*) FROM inbox WHERE session_id = ?1),
                    (SELECT count(*) FROM journal WHERE session_id = ?1)",
            [session],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        ).unwrap()
    };
    let payload = json!({
        "session_id":session,"request_id":"allowlist-message","input":{"kind":"message","text":"Fixture request"},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Read","Skill","SendParentMessage"]},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin}],
            "subagents":[{"name":"reader", "description":"Read fixture files", "tools":["Read"]}],
            "permission":{"preset":"workspace_default"},
        },
    });
    let before = counts();
    for (child, field, item, expected) in [
        (false, "agent.tools[1]", json!("Reed"), "Reed"),
        (true, "subagents[0].tools[1]", json!("Reed"), "Reed"),
        (false, "agent.tools[1]", json!(17), "expected a built-in tool name"),
        // TL-37: mixed plain and '!'-prefixed entries are refused at admission.
        (false, "agent.tools", json!(["Read", "!Bash"]), "cannot be mixed"),
        (true, "subagents[0].tools", json!(["Read", "!Bash"]), "cannot be mixed"),
        // TL-37: a non-"all" string is refused as a selection form.
        (false, "agent.tools", json!("everything"), "expected \"all\""),
        // TL-37: an exclusion naming an unknown built-in tool is refused.
        (false, "agent.tools[0]", json!(["!Reed"]), "Reed"),
        // TL-38: an unknown MCP service name in the subagent selection is refused.
        (true, "subagents[0].mcps", json!(["ghost"]), "unknown MCP service"),
        // SW-06: skills accepts only "all" or an array.
        (true, "subagents[0].skills", json!("inherit"), "or an array"),
    ] {
        let mut invalid = payload.clone();
        if field == "subagents[0].mcps" {
            invalid["config"]["subagents"][0]["mcps"] = item;
        } else if field == "subagents[0].skills" {
            invalid["config"]["subagents"][0]["skills"] = item;
        } else if field.ends_with("[1]") {
            let tools = if child {
                &mut invalid["config"]["subagents"][0]["tools"]
            } else {
                &mut invalid["config"]["agent"]["tools"]
            };
            *tools = json!(["Read", item]);
        } else if field.ends_with("[0]") {
            let tools = if child {
                &mut invalid["config"]["subagents"][0]["tools"]
            } else {
                &mut invalid["config"]["agent"]["tools"]
            };
            *tools = item;
        } else {
            let tools = if child {
                &mut invalid["config"]["subagents"][0]["tools"]
            } else {
                &mut invalid["config"]["agent"]["tools"]
            };
            *tools = item;
        }
        let reply = engine.client.post(format!("{}/sessions/inputs/submit", engine.origin))
            .bearer_auth(engine.bearer.as_str()).json(&invalid).send().await.unwrap();
        let status = reply.status();
        let rejected: Value = reply.json().await.unwrap();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        assert_eq!(rejected["error"]["code"], "INVALID_CONFIG");
        let detail = rejected["error"]["message"].as_str().unwrap();
        assert!(detail.starts_with(field) && detail.contains(expected), "{detail}");
        assert_eq!(counts(), before);
    }

    let receipt = engine.post("/sessions/inputs/submit", payload).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"allowlist-message"}));
    model.finish().await;
    engine.wait_for(session, "run.ended", false).await;
    engine.stop().await;
}

async fn parked(engine: &Engine, session: &str) -> Vec<Fact> {
    let rows = engine.wait_for(session, "approval.started", true).await;
    assert!(rows.iter().all(|row| !matches!(row.kind.as_str(), "tool.dispatched" | "tool.ended" | "step.ended" | "run.ended")));
    assert_eq!(fact(&rows, "approval.started").content["reviewer"], "user");
    rows
}

fn block(rows: &[Fact]) -> &str {
    fact(rows, "approval.started").content["block_id"].as_str().unwrap()
}

fn observed(ledger: &[Observation]) -> Vec<&str> {
    ledger.iter().map(|entry| entry.operation.as_str()).collect()
}

// @proves PM-24 SV-06 D-06 T-23 L-04
#[tokio::test]
// @scenario approval-deny-timeout@cdb92f17990f8cfe
// @scenario approval-before-dispatch@2464a66b9deab261
// @scenario write-custom-patch@b3695c1100df2e0d
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
// @scenario file-tool-real-paths@99a8eaf9705f635a
// @scenario permission-redline-env@a28fa08ecdc13df0
#[cfg(not(windows))]
async fn product_approval_uses_the_original_real_device_and_fails_closed_on_replacement_or_revocation() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = directory.path().canonicalize().unwrap();
    let original = fixture.join("original");
    let replacement = fixture.join("replacement");
    fs::create_dir(&original).unwrap();
    fs::create_dir(&replacement).unwrap();
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = fixture.join("credential.sha256");
    let mut file = OpenOptions::new().create_new(true).write(true).mode(0o600).open(&credential).unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    let device = Device::start(&original, &credential).await;
    let other = Device::start(&replacement, &credential).await;
    assert_ne!(device.runtime, other.runtime);
    let relay = Relay::start(&device).await;
    let tls = tls::LoopbackTls::start(&fixture, &relay.origin, &other.origin).await;
    let engine = Engine::start(&fixture).await;
    let sealed = encrypt(&engine.transport, token.as_str());
    let mut model = Model::start().await;
    let config = config(&model, &tls, &original, &sealed);
    let alias = original.join("alias.txt");
    let target = original.join("approved.txt");
    let decoy = original.join("decoy.txt");
    fs::write(&target, "original").unwrap();
    fs::write(&decoy, "decoy").unwrap();
    fs::write(replacement.join("alias.txt"), "replacement").unwrap();
    symlink("approved.txt", &alias).unwrap();

    let session = engine.new_run("recover", &config).await;
    model.write().await;
    let rows = parked(&engine, &session).await;
    let started = fact(&rows, "approval.started");
    assert_eq!(started.content["action"]["title"], "Apply Patch");
    assert_eq!(started.content["action"]["arguments"], arguments());
    let resolved = &started.content["action"]["resolved_file"];
    assert_eq!(resolved["resolved_path"], json!(target));
    assert_eq!(resolved["workspace_path"], json!(original));
    let snapshot = &started.content["action"]["device_directories"][DEVICE_REF];
    assert_eq!(snapshot["identity"]["device_id"], DEVICE_ID);
    assert_eq!(snapshot["identity"]["runtime_instance_id"], device.runtime);
    assert!(matches!(snapshot["sandbox"].as_str(), Some("none" | "seatbelt" | "bubblewrap")));
    assert_eq!(snapshot["directories"].as_object().unwrap().len(), 8);
    assert_eq!(observed(&relay.take()), ["identity", "capabilities", "file.stat", "file.stat"]);
    assert_eq!(fs::read_to_string(&target).unwrap(), "original");
    assert!(rows.iter().all(|row| !row.raw.contains(token.as_str())));

    // Fault injection in this isolated DB changes the live projection only.
    // The actual approval and its sealed input remain genuine HTTP admissions.
    assert_eq!(engine.database.execute(
        "UPDATE view_agent SET config = json_set(config, '$.devices.list[0].base_url', ?1,
            '$.devices.list[0].root', ?2, '$.workspaces.list[0].path', ?2) WHERE session_id = ?3 AND agent_id = 'm'",
        params![tls.replacement, replacement.to_str().unwrap(), session],
    ).unwrap(), 1);
    fs::remove_file(&alias).unwrap();
    symlink("decoy.txt", &alias).unwrap();
    let block_id = block(&rows);
    let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let dispatch = fact(&ended, "tool.dispatched");
    assert_eq!(dispatch.run, started.run);
    assert_eq!(dispatch.step, started.step);

    assert_eq!(dispatch.content, json!({"call_id":started.content["call_id"],"block_id":started.content["block_id"]}));
    assert_eq!(fact(&ended, "tool.ended").content["outcome"], "completed");
    assert!(ended.iter().all(|row| !row.raw.contains(token.as_str())));
    let recovery = relay.take();
    // The approved write reads the target's previous content before publishing
    // (TL-16): the declared change needs a reliable original.
    assert_eq!(
        observed(&recovery),
        ["identity", "capabilities", "file.stat", "file.read", "file.write"]
    );
    assert!(!recovery[0].authenticated);
    assert_eq!(recovery[1].runtime.as_deref(), Some(device.runtime.as_str()));
    assert_eq!(recovery[2].runtime.as_deref(), Some(device.runtime.as_str()));
    assert_eq!(fs::read_to_string(&target).unwrap(), format!("{APPROVED_CONTENT}\n"));
    assert_eq!(fs::read_to_string(&decoy).unwrap(), "decoy");
    assert_eq!(fs::read_to_string(replacement.join("alias.txt")).unwrap(), "replacement");
    let block_id = block(&rows);
    let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(receipt["error"]["code"], "BLOCK_NOT_FOUND");

    // An absolute locator selects its Device even with no active workspace.
    let mut located = config.clone();
    located["workspaces"].as_object_mut().unwrap().remove("active");
    let located_target = original.join("located.txt");
    let session = engine.new_run("located-patch", &located).await;
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "call_id":CALL, "name":"apply_patch",
        "input":format!("*** Begin Patch\n*** Add File: file://{DEVICE_REF}{}\n+located\n*** End Patch", located_target.display()),
    }})).await;
    let rows = parked(&engine, &session).await;
    assert!(!located_target.exists());
    let (status, _) = engine.respond_to_approval(&session, block(&rows), "approved").await;
    assert_eq!(status, StatusCode::OK);
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    assert_eq!(fact(&ended, "tool.ended").content["outcome"], "completed");
    assert_eq!(fs::read_to_string(&located_target).unwrap(), "located\n");
    relay.take();

    // Only the last path requires approval. The whole patch must wait, including
    // the new file and both endpoints of the move, and resume against frozen paths.
    let mut batch = config.clone();
    batch["permission"]["rules"] = json!([{"tools":"Write","decision":"ask","match":{"path_matches":"after.txt"}}]);
    let session = engine.new_run("batch-move", &batch).await;
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "call_id":CALL, "name":"apply_patch",
        "input":"*** Begin Patch\n*** Add File: extra.txt\n+extra\n*** Update File: located.txt\n*** Move to: after.txt\n-located\n+changed\n*** End Patch",
    }})).await;
    let rows = parked(&engine, &session).await;
    let frozen = &fact(&rows, "approval.started").content["action"]["resolved_file"]["patch_paths"];
    assert_eq!(frozen, &json!([original.join("extra.txt"), located_target, original.join("after.txt")]));
    assert!(!original.join("extra.txt").exists());
    assert!(!original.join("after.txt").exists());
    assert_eq!(fs::read_to_string(&located_target).unwrap(), "located\n");
    let (status, _) = engine.respond_to_approval(&session, block(&rows), "approved").await;
    assert_eq!(status, StatusCode::OK);
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let receipt = &fact(&ended, "tool.ended").content;
    assert_eq!(receipt["outcome"], "completed", "{receipt}");
    assert_eq!(receipt["file_changes"][1]["change"], "moved");
    assert!(!located_target.exists());
    assert_eq!(fs::read_to_string(original.join("after.txt")).unwrap(), "changed\n");
    assert_eq!(fs::read_to_string(original.join("extra.txt")).unwrap(), "extra\n");
    relay.take();

    // The last target is one a rule asks about. The entire call must wait even in proceed mode, and
    // a refusal leaves every file of it unwritten. The engine keeps no list of sensitive names of
    // its own: that this last file is `.env` is beside the point, the rule is what asks.
    let mut asked_tail = batch.clone();
    asked_tail["permission"]["rules"] = json!([{"tools":"Write","decision":"ask","match":{"path_matches":".env"},
        "reason":"The env file is not the model's to write without a person"}]);
    let session = engine.new_run("asked-tail", &asked_tail).await;
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "call_id":CALL, "name":"apply_patch",
        "input":"*** Begin Patch\n*** Add File: unapproved.txt\n+first\n*** Add File: .env\n+fixture\n*** End Patch",
    }})).await;
    let rows = parked(&engine, &session).await;
    let approval = &fact(&rows, "approval.started").content;
    assert_eq!(approval["action"]["resolved_file"]["patch_paths"],json!([original.join("unapproved.txt"),original.join(".env")]));
    assert!(!original.join("unapproved.txt").exists());
    let (status, _) = engine.respond_to_approval(&session, block(&rows), "rejected").await;
    assert_eq!(status, StatusCode::OK);
    model.finish().await;
    let denied = engine.wait_for(&session, "run.ended", false).await;
    assert_eq!(fact(&denied, "tool.ended").content["outcome"], "denied");
    assert!(!original.join("unapproved.txt").exists() && !original.join(".env").exists());
    assert!(relay.take().iter().all(|event| event.operation != "file.write"));

    // A competing writer publishes the second path after the first publication.
    // Add overwrites that file; a later failure keeps both confirmed writes.
    let gate = Arc::new(Gate::default());
    *relay.state.write_gate.lock().unwrap() = Some(gate.clone());
    let session = engine.new_run("batch-conflict", &batch).await;
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "call_id":CALL, "name":"apply_patch",
        "input":"*** Begin Patch\n*** Add File: first.txt\n+first\n*** Add File: race.txt\n+second\n*** Update File: missing.txt\n@@\n-absent\n+new\n*** Delete File: extra.txt\n*** End Patch",
    }})).await;
    timeout(WAIT, gate.arrived.notified()).await.unwrap();
    fs::write(original.join("race.txt"), "external").unwrap();
    gate.resume.notify_one();
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let receipt = &fact(&ended, "tool.ended").content;
    assert_eq!(receipt["outcome"], "failed", "{receipt}");
    let changes = receipt["file_changes"].as_array().unwrap();
    assert_eq!(changes.iter().map(|change| change["outcome"].as_str().unwrap()).collect::<Vec<_>>(),
        ["completed", "completed", "failed", "skipped"]);
    assert_eq!(changes[1]["change"],"modified");
    assert_eq!(fs::read_to_string(original.join("race.txt")).unwrap(), "second\n");
    assert_eq!(fs::read_to_string(original.join("extra.txt")).unwrap(), "extra\n");
    assert_eq!(fs::read_to_string(original.join("first.txt")).unwrap(), "first\n");
    assert_eq!(relay.take().iter().filter(|event| event.operation == "file.write").count(), 2);

    // Without confirmation of the destination write, never remove the source.
    relay.state.lose_write_receipt.store(true, std::sync::atomic::Ordering::Release);
    let session = engine.new_run("batch-unknown", &batch).await;
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "call_id":CALL, "name":"apply_patch",
        "input":"*** Begin Patch\n*** Update File: first.txt\n*** Move to: moved.txt\n@@\n-first\n+changed\n*** Delete File: extra.txt\n*** End Patch",
    }})).await;
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let receipt = &fact(&ended, "tool.ended").content;
    assert_eq!(receipt["outcome"], "interrupted", "{receipt}");
    assert_eq!(receipt["error"]["code"], "RESULT_UNKNOWN");
    assert_eq!(receipt["file_changes"][0]["outcome"], "interrupted");
    assert_eq!(fs::read_to_string(original.join("first.txt")).unwrap(), "first\n");
    assert_eq!(receipt["file_changes"][1]["outcome"], "skipped");
    assert_eq!(fs::read_to_string(original.join("moved.txt")).unwrap(), "changed\n");
    assert!(original.join("extra.txt").exists());
    assert_eq!(relay.take().iter().filter(|event| event.operation == "file.write").count(), 1);

    // Hold the verified target reply. A directory now occupies the source;
    // cleanup cannot delete it or undo the confirmed destination write.
    let gate = Arc::new(Gate::default());
    *relay.state.write_gate.lock().unwrap() = Some(gate.clone());
    let session = engine.new_run("move-cleanup-failed", &batch).await;
    // The failure splits one move into two receipts even at the 32-section limit.
    let tail: String = (1..=31).map(|i| format!("*** Add File: skipped-{i}\n+omit\n")).collect();
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "call_id":CALL, "name":"apply_patch",
        "input":format!("*** Begin Patch\n*** Update File: first.txt\n*** Move to: moved.txt\n@@\n-first\n+second\n{tail}*** End Patch"),
    }})).await;
    timeout(WAIT, gate.arrived.notified()).await.unwrap();
    fs::rename(original.join("first.txt"),original.join("preserved.txt")).unwrap();
    fs::create_dir(original.join("first.txt")).unwrap();
    gate.resume.notify_one();
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let receipt = &fact(&ended, "tool.ended").content;
    assert_eq!(receipt["outcome"], "failed", "{receipt}");
    let changes = receipt["file_changes"].as_array().unwrap();
    assert_eq!(changes.len(), 33);
    assert_eq!(changes[0]["outcome"], "completed");
    assert_eq!(changes[1]["outcome"], "failed");
    assert!(changes[2..].iter().all(|change|change["outcome"]=="skipped"));
    assert!((1..=31).all(|i| !original.join(format!("skipped-{i}")).exists()));
    assert_eq!(changes[0]["change"], "modified");
    assert_eq!(changes[0]["path"], json!(original.join("moved.txt")));
    assert_eq!(changes[1]["change"], "deleted");
    assert_eq!(changes[1]["path"], json!(original.join("first.txt")));
    assert_eq!(fs::read_to_string(original.join("moved.txt")).unwrap(), "second\n");
    assert!(original.join("first.txt").is_dir() && original.join("extra.txt").exists());
    relay.take();

    let session = engine.new_run("different-runtime", &config).await;
    model.write().await;
    let rows = parked(&engine, &session).await;
    relay.take();
    *relay.state.upstream.lock().unwrap() = other.origin.clone();
    let block_id = block(&rows);
    let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    assert!(!ended.iter().any(|row| row.kind == "tool.dispatched"));
    assert_eq!(fact(&ended, "tool.ended").content["deny_basis"]["code"], "RUNTIME_INSTANCE_MISMATCH");
    assert_eq!(relay.take(), [Observation { operation: "identity".into(), authenticated: false, runtime: None }]);
    *relay.state.upstream.lock().unwrap() = device.origin.clone();

    for (request_id, reason, expected) in [
        ("reject", None, "The user denied this operation."),
        ("reject-with-reason", Some("请保留原文件"), "The user denied this operation: 请保留原文件"),
    ] {
        let session = engine.new_run(request_id, &config).await;
        model.write().await;
        let rows = parked(&engine, &session).await;
        relay.take();
        let block_id = block(&rows);
        let mut answer = json!({"kind":"approval","decision":"rejected"});
        if let Some(reason) = reason {
            answer["reason"] = json!(reason);
        }
        let receipt = engine.post("/sessions/blocks/respond", json!({
            "session_id":session,"block_id":block_id,"response":answer,
        })).await;
        assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));

        let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
        let mut results = turn.request["input"].as_array().unwrap().iter()
            .filter(|item| item["type"] == "custom_tool_call_output" && item["call_id"] == CALL);
        let output = results.next().expect("the model receives the denied tool result");
        assert!(results.next().is_none(), "the model receives the result once");
        let text = output["output"].as_str().unwrap().strip_prefix("<tool-result ")
            .and_then(|output| output.split_once('>')).map(|(_, body)| body)
            .and_then(|body| body.strip_suffix("</tool-result>")).expect("the tool result body");
        assert_eq!(text, expected);
        Model::answer_turn(turn, "response.output_text.delta", json!({"delta":"Fixture finished"}));

        let ended = engine.wait_for(&session, "run.ended", false).await;
        let approval = &fact(&ended, "approval.ended").content;
        assert_eq!(approval["block_id"], block_id);
        assert_eq!(approval["outcome"], "rejected");
        assert_eq!(approval.get("reason").and_then(Value::as_str), reason);
        let tool = &fact(&ended, "tool.ended").content;
        assert_eq!(tool["call_id"], CALL);
        assert_eq!(tool["outcome"], "denied");
        assert_eq!(tool["message"]["content"], expected);
        assert_eq!(tool["deny_basis"]["responder"], "user");
        assert!(!ended.iter().any(|row| row.kind == "tool.dispatched"));
        assert!(relay.take().is_empty());
    }

    for (id, presence, attitude, extra_rule) in [
        ("explicit-deny", "attended", "proceed", true),
        ("unattended", "unattended", "cautious", false),
        ("explicit-ai-deny", "attended", "ai_review", true),
    ] {
        let mut denied = config.clone();
        denied["permission"]["presence"] = json!(presence);
        denied["permission"]["attitude"] = json!(attitude);
        if extra_rule {
            denied["permission"]["rules"].as_array_mut().unwrap()
                .push(json!({"tools":"Write","decision":"deny"}));
        }
        if attitude == "ai_review" {
            denied["permission"]["reviewer"] = json!({"model": denied["models"][0], "timeout_s": 30});
        }
        let session = engine.new_run(id, &denied).await;
        model.write().await;
        model.finish().await;
        let ended = engine.wait_for(&session, "run.ended", false).await;
        assert!(!ended.iter().any(|row| matches!(row.kind.as_str(), "approval.started" | "tool.dispatched")), "{id}");
        assert_eq!(fact(&ended, "tool.ended").content["outcome"], "denied", "{id}");
        assert!(relay.take().iter().all(|seen| seen.operation != "file.write"));
    }

    for (request, verdict) in [("ai-missing-model-ask", "ask"), ("ai-missing-model-undecided", "undecided")] {
        let mut missing = config.clone();
        missing["permission"]["attitude"] = json!("ai_review");
        missing["permission"]["reviewer"] = json!({"model": null, "timeout_s": 30});
        if verdict == "undecided" {
            missing["permission"]["rules"] = json!([]);
            missing["permission"]["paths"]["write"]["allow"] = json!([]);
        }
        let session = engine.new_run(request, &missing).await;
        model.write().await;
        model.finish().await;
        let ended = engine.wait_for(&session, "run.ended", false).await;
        let start = fact(&ended, "approval.started");
        assert_eq!(start.content["reviewer"], "ai");
        assert_eq!(start.content["reason"]["verdict"], verdict);
        assert_eq!(fact(&ended, "approval.ended").content["outcome"], "unavailable");
        assert!(!ended.iter().any(|row| row.kind == "tool.dispatched"));
        assert!(relay.take().iter().all(|seen| seen.operation != "file.write"));
    }

    let session = engine.new_run("rotate-before-send", &config).await;
    model.write().await;
    let rows = parked(&engine, &session).await;
    relay.take();
    let gate = Arc::new(Gate::default());
    *relay.state.clock_gate.lock().unwrap() = Some(gate.clone());
    let block_id = block(&rows);
    let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    timeout(WAIT, gate.arrived.notified()).await.unwrap();
    assert_eq!(engine.database.execute(
        "UPDATE products SET product_key_version = 2 WHERE id = ?1", [PRODUCT],
    ).unwrap(), 1);
    gate.resume.notify_one();
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let rejected = fact(&ended, "tool.ended");
    assert_eq!(rejected.content["outcome"], "failed");
    assert_eq!(rejected.content["message"]["metadata"]["code"], "AUTHORIZATION_REVOKED");
    assert_eq!(observed(&relay.take()), ["identity", "capabilities"]);
    assert_eq!(fs::read_to_string(&decoy).unwrap(), "decoy");

    engine.stop().await;
    tls.stop().await;
    device.stop().await;
    other.stop().await;
}

// @scenario engine-no-resource-catalog@c13c2b66c1a1deae
#[tokio::test]
#[cfg(not(windows))]
async fn request_device_definition_and_capability_control_the_build_alias() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let first = root.join("first");
    let second = root.join("second");
    for (path, content) in [(&first, "first definition"), (&second, "replacement definition")] {
        fs::create_dir(path).unwrap();
        fs::write(path.join("marker.txt"), content).unwrap();
    }
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = root.join("credential.sha256");
    let mut file = OpenOptions::new().create_new(true).write(true).mode(0o600).open(&credential).unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    let first_device = Device::start(&first, &credential).await;
    let second_device = Device::start(&second, &credential).await;
    let first_relay = Relay::start(&first_device).await;
    let second_relay = Relay::start(&second_device).await;
    let engine = Engine::start(&root).await;
    let mut model = Model::start_for("Read").await;
    let token = encrypt(&engine.transport, token.as_str());
    let mut config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Read","Bash"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,"timeout_s":30,"max_retries":0}],
        "devices":{"list":[{"id":"build","type":"http","device_id":DEVICE_ID,
            "root":first,"base_url":first_relay.origin,"token":token}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"build","path":first}]},
        "permission":{"preset":"full_auto"},
    });
    let session = engine.new_run("resource-route", &config).await;
    for (call, expected, route) in [
        ("original", "first definition", &first_relay),
        ("replacement", "replacement definition", &second_relay),
    ] {
        if call == "replacement" {
            config["devices"]["list"][0]["base_url"] = json!(second_relay.origin);
            config["devices"]["list"][0]["root"] = json!(second);
            config["workspaces"]["list"][0]["path"] = json!(second);
            assert_eq!(engine.post("/sessions/inputs/submit", json!({
                "session_id":session,"request_id":call,"input":{"kind":"message","text":"Replace build."},"config":config,
            })).await, json!({"status":"accepted","request_id":call}));
        }
        let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
        assert!(first_relay.take().is_empty());
        assert!(second_relay.take().is_empty());
        Model::answer_turn(turn, "response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call","call_id":call,"name":"Read","arguments":"{\"path\":\"marker.txt\"}",
        }}));
        model.finish().await;
        let rows = wait_for_tool_run(&engine, &session, call).await;
        let result = &rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call).unwrap().content;
        assert_eq!(result["outcome"], "completed");
        assert_eq!(result["message"]["content"], expected);
        let log = route.take();
        assert!(observed(&log).contains(&"capabilities"));
        assert!(observed(&log).contains(&"file.read"));
        assert!(first_relay.take().is_empty());
        assert!(second_relay.take().is_empty());
    }

    // The very same definition and token must also execute in the replacement workspace.
    let session = engine.new_run("resource-shell", &config).await;
    model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"function_call","call_id":"shell","name":"Bash",
        "arguments":"{\"command\":\"cat marker.txt\"}",
    }})).await;
    model.finish().await;
    let rows = wait_for_tool_run(&engine, &session, "shell").await;
    let result = &fact(&rows, "tool.ended").content;
    assert_eq!(result["outcome"], "completed", "{result}");
    assert!(result["message"]["content"].as_str().is_some_and(|text| text.contains("replacement definition")), "{result}");
    assert!(first_relay.take().is_empty());
    let log = second_relay.take();
    assert!(observed(&log).contains(&"capabilities"));
    assert!(observed(&log).contains(&"exec"));
    engine.stop().await;
    first_device.stop().await;
    second_device.stop().await;
}

// @scenario bash-frozen-execution@08271edeff0f99ea
#[tokio::test]
#[cfg(not(windows))]
async fn bash_locator_approval_uses_the_frozen_device_identity() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = directory.path().canonicalize().unwrap();
    let active = fixture.join("active");
    let original = fixture.join("original");
    let cwd = original.join("chosen");
    fs::create_dir(&active).unwrap();
    fs::create_dir_all(&cwd).unwrap();

    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = fixture.join("credential.sha256");
    let mut digest = OpenOptions::new().create_new(true).write(true).mode(0o600)
        .open(&credential).unwrap();
    writeln!(digest, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(digest);
    let profile = fixture.join("run-profile.json");
    let mut profile_file = OpenOptions::new().create_new(true).write(true).mode(0o600)
        .open(&profile).unwrap();
    write!(
        profile_file,
        "{}",
        json!({"allow_unsandboxed":true, "stdio_cwd":original}),
    ).unwrap();
    drop(profile_file);

    let active_device = Device::start(&active, &credential).await;
    let device = Device::start_with_profile(&original, &credential, Some(&profile)).await;
    let replacement = Device::start_with_profile(&original, &credential, Some(&profile)).await;
    assert_ne!(device.runtime, replacement.runtime);
    let active_relay = Relay::start(&active_device).await;
    let relay = Relay::start(&device).await;
    let tls = tls::LoopbackTls::start(&fixture, &relay.origin, &active_relay.origin).await;
    let engine = Engine::start(&fixture).await;
    let mut model = Model::start_for("Bash").await;
    let sealed = encrypt(&engine.transport, token.as_str());
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Bash"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,
            "timeout_s":30,"max_retries":0}],
        "devices":{"list":[
            {"id":"active-device","device_id":DEVICE_ID,"type":"http","root":active,
                "base_url":tls.replacement,"tls_ca_pem":tls.ca_pem,"token":sealed},
            {"id":DEVICE_REF,"device_id":DEVICE_ID,"type":"http","root":original,
                "base_url":tls.origin,"tls_ca_pem":tls.ca_pem,"token":sealed}
        ]},
        "workspaces":{"active":"active-space","list":[
            {"id":"active-space","device":"active-device","path":active},
            {"id":"requested-space","device":DEVICE_REF,"path":original}
        ]},
        "permission":{"presence":"attended","attitude":"proceed","description":"Fixture approval",
            "rules":[{"tools":"Bash","decision":"ask"}],
            "paths":{"write":{"allow":["*"]},"read":{"deny":[]}}},
    });
    let locator = format!("file://{DEVICE_REF}{}", cwd.display());
    for (request, replace_device) in [("original-runtime", false), ("replacement-runtime", true)] {
        let session = engine.new_run(request, &config).await;
        let arguments = json!({"command":format!("printf approved > {request}.txt"),"cwd":locator});
        model.answer("response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call","call_id":request,"name":"Bash","arguments":arguments.to_string(),
        }})).await;
        let rows = parked(&engine, &session).await;
        let action = &fact(&rows, "approval.started").content["action"];
        assert_eq!(action["arguments"], arguments);
        assert_eq!(action["bash_execution"], json!({
            "device_id": DEVICE_REF, "stable_device_id": DEVICE_ID, "cwd": cwd,
            "sandbox_paths": null,
        }));
        assert!(action.get("resolved_paths").is_none());
        assert_eq!(
            action["device_directories"][DEVICE_REF]["identity"]["runtime_instance_id"],
            device.runtime,
        );
        assert!(rows.iter().all(|row| row.kind != "tool.dispatched"));
        assert!(active_relay.take().is_empty());
        assert_eq!(observed(&relay.take()), ["identity", "capabilities", "file.stat"]);

        if replace_device {
            *relay.state.upstream.lock().unwrap() = replacement.origin.clone();
        }
        let block_id = block(&rows);
        let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
        model.finish().await;
        let ended = engine.wait_for(&session, "run.ended", false).await;
        let result = &fact(&ended, "tool.ended").content;
        let log = relay.take();
        let marker = cwd.join(format!("{request}.txt"));
        if replace_device {
            assert_eq!(result["outcome"], "denied");
            assert_eq!(result["deny_basis"]["code"], "RUNTIME_INSTANCE_MISMATCH");
            assert!(ended.iter().all(|row| row.kind != "tool.dispatched"));
            assert_eq!(observed(&log), ["identity"]);
            assert!(!marker.exists());
        } else {
            assert_eq!(result["outcome"], "completed");
            let dispatch = &fact(&ended, "tool.dispatched").content;
            let approval = &fact(&rows, "approval.started").content;

            assert_eq!(*dispatch, json!({"call_id":approval["call_id"],"block_id":approval["block_id"]}));
            let executions: Vec<_> = log.iter().filter(|entry| entry.operation == "exec").collect();
            assert_eq!(executions.len(), 1);
            assert_eq!(executions[0].runtime.as_deref(), Some(device.runtime.as_str()));
            assert_eq!(fs::read_to_string(marker).unwrap(), "approved");
        }
        assert!(active_relay.take().is_empty());
    }
    engine.stop().await;
    tls.stop().await;
    active_device.stop().await;
    device.stop().await;
    replacement.stop().await;
}

// @scenario copy-file-resolved-paths@c4b74460e7d81c36
#[tokio::test]
#[cfg(not(windows))]
async fn copy_file_approval_keeps_both_endpoints_and_rejects_replaced_runtime() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let source = root.join("copy-source");
    let target = root.join("copy-target");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&target).unwrap();
    fs::write(source.join("original.txt"), "approved source").unwrap();
    fs::write(source.join("decoy.txt"), "decoy source").unwrap();
    let alias = source.join("alias.txt");
    symlink("original.txt", &alias).unwrap();

    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = root.join("credential.sha256");
    let mut digest = OpenOptions::new().create_new(true).write(true).mode(0o600)
        .open(&credential).unwrap();
    writeln!(digest, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(digest);
    let source_device = Device::start(&source, &credential).await;
    let target_device = Device::start(&target, &credential).await;
    let replacement = Device::start(&target, &credential).await;
    assert_ne!(target_device.runtime, replacement.runtime);
    let source_relay = Relay::start(&source_device).await;
    let target_relay = Relay::start(&target_device).await;
    let tls = tls::LoopbackTls::start(&root, &source_relay.origin, &target_relay.origin).await;
    let engine = Engine::start(&root).await;
    let mut model = Model::start_for("CopyFile").await;
    let sealed = encrypt(&engine.transport, token.as_str());
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["CopyFile"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,
            "timeout_s":30,"max_retries":0}],
        "devices":{"list":[
            {"id":"source","device_id":DEVICE_ID,"type":"http","root":source,
                "base_url":tls.origin,"tls_ca_pem":tls.ca_pem,"token":sealed},
            {"id":"target","device_id":DEVICE_ID,"type":"http","root":target,
                "base_url":tls.replacement,"tls_ca_pem":tls.ca_pem,"token":sealed}
        ]},
        "workspaces":{"active":"source-space","list":[
            {"id":"source-space","device":"source","path":source},
            {"id":"target-space","device":"target","path":target}
        ]},
        "permission":{"presence":"attended","attitude":"proceed","description":"Approve the fixture copy",
            "rules":[{"tools":"CopyFile","decision":"ask"}],"paths":{"write":{"allow":["*"]}}},
    });

    for (request, replace_device) in [("approved-copy", false), ("replaced-copy", true)] {
        let destination = target.join(format!("{request}.txt"));
        let arguments = json!({
            "source_path":"alias.txt",
            "target_path":format!("file://target{}", destination.display()),
        });
        let session = engine.new_run(request, &config).await;
        model.answer("response.output_item.done", json!({"output_index":0,"item":{
            "type":"function_call","call_id":request,"name":"CopyFile","arguments":arguments.to_string(),
        }})).await;
        let rows = parked(&engine, &session).await;
        let action = &fact(&rows, "approval.started").content["action"];
        let resolved = json!({
            "source":{"device_id":"source","resolved_path":source.join("original.txt")},
            "target":{"device_id":"target","resolved_path":destination}
        });
        assert_eq!(action["arguments"], arguments);
        assert_eq!(action["resolved_paths"], resolved);
        assert_eq!(action["device_directories"]["source"]["identity"]["runtime_instance_id"], source_device.runtime);
        assert_eq!(action["device_directories"]["target"]["identity"]["runtime_instance_id"], target_device.runtime);
        assert_eq!(observed(&source_relay.take()), ["identity", "capabilities", "file.stat"]);
        assert_eq!(observed(&target_relay.take()), ["identity", "capabilities", "file.stat"]);
        assert!(!destination.exists());

        if replace_device {
            *target_relay.state.upstream.lock().unwrap() = replacement.origin.clone();
        } else {
            // Change only the live projection and the symlink, leaving the
            // committed approval and its device definitions intact.
            assert_eq!(engine.database.execute(
                "UPDATE view_agent SET config = json_set(config, '$.workspaces.active', 'target-space')
                WHERE session_id = ?1 AND agent_id = 'm'",
                [&session],
            ).unwrap(), 1);
            fs::remove_file(&alias).unwrap();
            symlink("decoy.txt", &alias).unwrap();
        }
        let block_id = block(&rows);
        let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
        model.finish().await;
        let ended = engine.wait_for(&session, "run.ended", false).await;
        let result = &fact(&ended, "tool.ended").content;
        let source_log = source_relay.take();
        let target_log = target_relay.take();
        if replace_device {
            assert_eq!(result["outcome"], "denied");
            assert_eq!(result["deny_basis"]["code"], "RUNTIME_INSTANCE_MISMATCH");
            assert!(ended.iter().all(|row| row.kind != "tool.dispatched"));
            assert_eq!(observed(&target_log), ["identity"]);
            assert!(!observed(&source_log).contains(&"file.read"));
            assert!(!destination.exists());
        } else {
            assert_eq!(result["outcome"], "completed");
            let dispatch = &fact(&ended, "tool.dispatched").content;
            let approval = &fact(&rows, "approval.started").content;

            assert_eq!(*dispatch, json!({"call_id":approval["call_id"],"block_id":approval["block_id"]}));
            assert_eq!(result["file_change"]["device_id"], "target");
            assert_eq!(result["file_change"]["path"], json!(destination));
            assert_eq!(fs::read_to_string(destination).unwrap(), "approved source");
            // One chunked append to the approved target: one `begin`, one chunk, one `commit`
            // (DV-36), and no one-shot write anywhere.
            assert_eq!(source_log.iter().filter(|entry| entry.operation == "file.read").count(), 1);
            assert_eq!(target_log.iter().filter(|entry| entry.operation == "file.write:begin").count(), 1);
            assert_eq!(target_log.iter().filter(|entry| entry.operation == "file.write:commit").count(), 1);
            assert!(target_log.iter().all(|entry| entry.operation != "file.write"), "no one-shot write");
            fs::remove_file(&alias).unwrap();
            symlink("original.txt", &alias).unwrap();
        }
    }
    engine.stop().await;
    tls.stop().await;
    source_device.stop().await;
    target_device.stop().await;
    replacement.stop().await;
}

async fn wait_for_tool_run(engine: &Engine, session: &str, call: &str) -> Vec<Fact> {
    timeout(WAIT, async {
        loop {
            let rows = engine.journal(session);
            if let Some(ended) = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call)
                && rows.iter().any(|row| row.kind == "run.ended" && row.run == ended.run)
            {
                return rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap_or_else(|_| panic!("missing durable terminal row for {call}"))
}

fn assert_skill_result(result: &Value, target: &str, path: &Path, expected_body: &str) {
    let content = result["message"]["content"].as_str().unwrap();
    let (location, body) = content.split_once("\n\n").expect("Skill returns its location and body");
    let (_, location) = location.split_once(": ").expect("Skill identifies its directory");
    assert_eq!(Some(location), anywhere_engine_store::resource_locator::device_file_uri(target, path.to_str().unwrap()).as_deref());
    assert_eq!(body.trim_end(), expected_body.trim_end());
}

// A copy is located by its version path alone (SW-04): the result names the
// directory the Device handed back, and no sync record is written anywhere.
fn skill_copy_directory(result: &Value, target: &str) -> String {
    let content = result["message"]["content"].as_str().unwrap();
    let (location, _) = content.split_once("\n\n").expect("Skill returns its location and body");
    let (_, location) = location.split_once(": ").expect("Skill identifies its directory");
    location.strip_prefix(&format!("file://{target}")).expect("the copy's absolute path").to_owned()
}

fn assert_no_skill_record(result: &Value, call: &str) {
    assert!(result.get("tool_state_update").is_none(), "{call}: Skill must not write a sync record: {result}");
}

// @scenario asset-atomic-publication@35ea79901752d0e7
// @scenario skill-sync@49b8bb337291c381
// @scenario skill-explicit-target-device@1f53e4dbd838cbd0
// @scenario skill-loading-boundaries@9145dd8c2013c730
// @scenario command-tool-outcome-boundaries@72cb0121f0d3e9c7
// @proves SW-01 SW-02 SW-03 SW-04 SW-05 SW-07 SW-08 DV-14 PM-21 PM-22
#[tokio::test]
#[cfg(not(windows))]
async fn skill_uses_real_devices_version_paths_and_explicit_approval() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let catalog = root.join("catalog");
    let source_dir = catalog.join("fixture-skill");
    let target_root = root.join("target-data");
    let alternate_root = root.join("alternate-data");
    let workspace = alternate_root.join("workspace");
    fs::create_dir_all(source_dir.join("refs")).unwrap();
    fs::create_dir(&target_root).unwrap();
    fs::create_dir_all(&workspace).unwrap();
    let body = "---\nname: fixture-skill\n---\n正文 fixture\n";
    fs::write(source_dir.join("SKILL.md"), body).unwrap();
    fs::write(source_dir.join("refs/fixture.txt"), "asset fixture").unwrap();
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = root.join("credential.sha256");
    let mut file = OpenOptions::new().create_new(true).write(true).mode(0o600).open(&credential).unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    let source = Device::start(&catalog, &credential).await;
    let target = Device::start_named(&target_root, &credential, "fixture-skill-target", None).await;
    let alternate = Device::start_named(&alternate_root, &credential, "fixture-skill-alternate", None).await;
    let source_relay = Relay::start(&source).await;
    let target_relay = Relay::start(&target).await;
    let alternate_relay = Relay::start(&alternate).await;
    let engine = Engine::start(&root).await;
    let credential = encrypt(&engine.transport, token.as_str());
    let mut model = Model::start_for("Skill").await;
    let mut config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Skill"],
            "skills":[{"name":"fixture-skill","description":"Use the temporary fixture.","device":"source","path":source_dir}]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,"timeout_s":30,"max_retries":0}],
        "devices":{"list":[
            {"id":"source","type":"http","device_id":DEVICE_ID,"root":catalog,"base_url":source_relay.origin,"token":credential},
            {"id":"target","type":"http","device_id":"fixture-skill-target","root":target_root,"base_url":target_relay.origin,"token":credential},
            {"id":"alternate","type":"http","device_id":"fixture-skill-alternate","root":alternate_root,"base_url":alternate_relay.origin,"token":credential},
        ]},
        "workspaces":{"active":"current","list":[{"id":"current","device":"alternate","path":workspace}]},
        "permission":{"presence":"attended","attitude":"proceed","description":"Skill fixture","paths":{"write":{"allow":["{workspace}"]}}},
    });
    let denied_assets = target_root.join("assets");
    let restricted_target_paths = json!({
        "write":{"allow":["{workspace}"],"deny":[denied_assets]},
        "read":{"deny":[denied_assets]},
    });
    let relays = [&source_relay, &target_relay, &alternate_relay];
    let invalid_session = engine.new_run("invalid-skill-target", &config).await;
    for (call, args, outcome) in [
        ("no-device-id", json!({"skill":"fixture-skill"}), "failed"),
        ("no-skill", json!({"device_id":"target"}), "failed"),
        ("unknown-device-id", json!({"skill":"fixture-skill","device_id":"absent"}), "denied"),
    ] {
        if call != "no-device-id" {
            assert_eq!(engine.post("/sessions/inputs/submit", json!({
                "session_id":invalid_session,"request_id":call,"input":{"kind":"message","text":"fixture request"},
            })).await, json!({"status":"accepted","request_id":call}));
        }
        let turn = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
        let tool = turn.request["tools"].as_array().unwrap().iter()
            .find(|tool| tool["name"] == "Skill").unwrap();
        assert_eq!(tool["parameters"]["properties"]["device_id"]["type"], "string");
        assert!(tool["parameters"]["properties"]["device_id"].get("enum").is_none());
        Model::answer_skill(turn, call, args);
        model.finish().await;
        let rows = wait_for_tool_run(&engine, &invalid_session, call).await;
        let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call).unwrap();
        assert_eq!(ended.content["outcome"], outcome, "{call}: {}", ended.content);
        if call == "unknown-device-id" {
            assert_eq!(ended.content["deny_basis"]["code"], "DEVICE_NOT_FOUND");
        }
        assert!(ended.content.get("tool_state_update").is_none());
        assert!(!rows.iter().any(|row| matches!(row.kind.as_str(), "approval.started" | "tool.dispatched")));
        for relay in relays {
            assert!(relay.take().is_empty(), "invalid Skill contacted a device: {call}");
        }
    }

    let count = |ops: &[Observation], operation: &str| {
        ops.iter().filter(|entry| entry.operation == operation).count()
    };
    // The version path is fixed by the skill name and the declared version
    // (SW-04, SW-05): `<data root>/assets/skills/<name>/<version>/`.
    let version_directory = |data_root: &Path, version: &str| {
        data_root.join("assets/skills/fixture-skill").join(version)
    };
    // A declared version, or the default one when the request omits it.
    let with_version = |config: &Value, version: Option<&str>| {
        let mut config = config.clone();
        match version {
            Some(version) => config["agent"]["skills"][0]["version"] = json!(version),
            None => {
                config["agent"]["skills"][0].as_object_mut().unwrap().remove("version");
            }
        }
        config
    };
    let session = engine.new_run("first-skill", &config).await;
    // (call, target, publish, declared version): whether this call must move
    // the directory, and which version path it reads or publishes.
    for (turn, target_id, publish, version) in [
        ("first", "target", true, None),
        ("alternate", "alternate", true, None),
        ("cache", "target", false, None),
        ("alternate-cache", "alternate", false, None),
        ("revised", "target", true, Some("v2")),
        ("default-again", "target", false, None),
        ("missing", "target", true, None),
        ("unknown-publication", "target", true, Some("new")),
    ] {
        let (selected_root, selected_relay, idle_relay) = if target_id == "target" {
            (&target_root, &target_relay, &alternate_relay)
        } else {
            (&alternate_root, &alternate_relay, &target_relay)
        };
        let expected_copy = version_directory(selected_root, version.unwrap_or("v-default"));
        if turn == "revised" {
            // A new version is a new path; the previous version's directory is
            // left exactly as it was (SW-04).
            assert!(version_directory(&target_root, "v-default").is_dir());
            config["agent"]["skills"][0]["description"] = json!("Use the revised request fixture.");
        }
        if turn == "unknown-publication" {
            target_relay.state.omit_unpack_certainty.store(true, std::sync::atomic::Ordering::Release);
        }
        if turn == "missing" {
            fs::remove_dir_all(&expected_copy).unwrap();
        }
        let mut request_config = with_version(&config, version);
        if turn == "missing" {
            // Agent path policy on the target denies the asset directory. The
            // Skill tool is independent of it (SW-03) and still publishes.
            request_config["permission"]["device_paths"]["target"] = restricted_target_paths.clone();
        }
        if turn != "first" {
            assert_eq!(engine.post("/sessions/inputs/submit", json!({
                "session_id":session,"request_id":turn,"input":{"kind":"message","text":"fixture request"},"config":request_config,
            })).await, json!({"status":"accepted","request_id":turn}));
        }
        let reply = timeout(WAIT, model.turns.recv()).await.unwrap().unwrap();
        let description = config["agent"]["skills"][0]["description"].as_str().unwrap();
        let prompt = model.skill_prompt.lock().unwrap().take().unwrap();
        assert!(prompt.contains(&format!("<skill name=\"fixture-skill\">{description}</skill>")));
        assert!(!prompt.contains("正文 fixture"));
        if turn == "revised" {
            assert!(!prompt.contains("Use the temporary fixture."));
        }
        for relay in relays {
            assert!(relay.take().is_empty(), "device touched before Skill: {turn}");
        }
        Model::answer_skill(reply, turn, json!({"skill":"fixture-skill","device_id":target_id}));
        model.finish().await;
        let rows = wait_for_tool_run(&engine, &session, turn).await;
        let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == turn).unwrap();
        let source_ops = source_relay.take();
        let target_ops = selected_relay.take();
        assert!(idle_relay.take().is_empty(), "unselected target contacted: {turn}");
        assert_eq!(count(&source_ops, "asset.pack:begin"), usize::from(publish), "{turn}: one snapshot per sync");
        assert_eq!(count(&target_ops, "asset.unpack:begin"), usize::from(publish), "{turn}: one chunked landing per sync");
        assert_eq!(count(&target_ops, "asset.unpack:commit"), usize::from(publish), "{turn}: it is published");
        assert_eq!(count(&source_ops, "asset.pack"), 0, "{turn}: no whole-package read");
        assert_eq!(count(&target_ops, "asset.unpack"), 0, "{turn}: no whole-package landing");
        // No sync record is kept: neither a copy hit nor a transfer writes one.
        assert_no_skill_record(&ended.content, turn);
        if turn == "unknown-publication" {
            // The Device executed the landing but its receipt lost its
            // certainty. The call ends as `RESULT_UNKNOWN`: nothing is read
            // from a copy the engine could not confirm (TL-16, DV-14).
            assert_eq!(ended.content["outcome"], "interrupted", "{target_ops:?}");
            assert_eq!(ended.content["error"]["code"], "RESULT_UNKNOWN");
            assert_eq!(count(&target_ops, "file.read"), 0);
            assert_no_skill_record(&ended.content, turn);
            continue;
        }
        assert_eq!(ended.content["outcome"], "completed", "{turn}: {}", ended.content);
        assert_skill_result(&ended.content, target_id, &expected_copy, body);
        assert_eq!(skill_copy_directory(&ended.content, target_id), expected_copy.to_str().unwrap(), "{turn}");
        assert_eq!(fs::read_to_string(expected_copy.join("SKILL.md")).unwrap(), body, "{turn}");
        assert_eq!(fs::read_to_string(expected_copy.join("refs/fixture.txt")).unwrap(), "asset fixture", "{turn}");
        // SW-08: the manifest is the Engine's own packing declaration, carried
        // inside the archive as one ordinary member and so landed with the
        // copy. It names the skill and version and lists the relative paths of
        // every packed file; it is not a landing record, so it carries no time.
        let manifest: Value = serde_json::from_str(&fs::read_to_string(expected_copy.join("MANIFEST.json")).unwrap()).unwrap();
        let version = version.unwrap_or("v-default");
        assert_eq!(manifest, json!({"name":"fixture-skill","version":version,
            "entries":["SKILL.md","refs/fixture.txt"]}), "{turn}");
        // Only the declared version is published or read: the other version's
        // directory is never written by this call.
        if publish {
            assert_eq!(expected_copy.parent().unwrap(), selected_root.join("assets/skills/fixture-skill"));
        } else {
            assert!(source_ops.is_empty(), "{turn}: an existing version path is read without the source");
        }
        if turn == "revised" || turn == "default-again" {
            // The default version's copy was published by `first` and must be
            // untouched by the version change and by switching back.
            assert_eq!(
                fs::read_to_string(version_directory(&target_root, "v-default").join("refs/fixture.txt")).unwrap(),
                "asset fixture"
            );
        }
        let public = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
        let location = &public["snapshot"]["agents"][0]["workspace"];
        assert_eq!(location["id"], "current", "{turn}");
        assert_eq!(location["cwd"], json!(workspace), "{turn}");
        let uri = anywhere_engine_store::resource_locator::device_file_uri("alternate", workspace.to_str().unwrap()).unwrap();
        assert_eq!(location["cwd_uri"], uri);
        assert_eq!(location["list"], json!([{"id":"current","device":"alternate","cwd":workspace,"root_uri":uri,"cwd_uri":uri}]));
    }

    // Another session and another agent read the same version: the copy is
    // located by its path, not by who asks, so nothing is moved again (SW-04).
    let default_copy = version_directory(&target_root, "v-default");
    let mut other_config = config.clone();
    other_config["agent"]["name"] = json!("other");
    let other = engine.new_run("other-session-skill", &other_config).await;
    model.skill("other-session", "fixture-skill", "target").await;
    model.finish().await;
    let rows = wait_for_tool_run(&engine, &other, "other-session").await;
    let ended = &rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == "other-session").unwrap().content;
    assert_eq!(ended["outcome"], "completed", "{ended}");
    assert_skill_result(ended, "target", &default_copy, body);
    assert_no_skill_record(ended, "other-session");
    assert!(source_relay.take().is_empty(), "an existing version path needs no transfer for a new session");
    let target_ops = target_relay.take();
    assert_eq!(count(&target_ops, "asset.unpack"), 0);
    assert_eq!(count(&target_ops, "file.read"), 1);
    assert!(alternate_relay.take().is_empty());
    // Nothing named a sync record for any session or agent.
    let recorded: i64 = engine.database.query_row(
        "SELECT count(*) FROM view_tool_state WHERE key LIKE 'skill-sync:%'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(recorded, 0, "the skill-sync tool state key is retired");

    // A hot request that declares an empty version is refused when its
    // configuration is loaded (SW-01); no Device is contacted for it.
    let mut hot_config = config.clone();
    hot_config["agent"]["skills"][0]["version"] = json!("");
    hot_config["permission"]["device_paths"]["target"] = restricted_target_paths.clone();
    let call = "hot-empty-version";
    for invalid in ["", ".", "..", "v3/next", "v3\\next", "v3:next"] {
        hot_config["agent"]["skills"][0]["version"] = json!(invalid);
        let (status, response) = engine.post_status("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":call,"input":{"kind":"message","text":"fixture request"},"config":hot_config,
        })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "version {invalid:?}: {response}");
        assert_eq!(response["error"]["code"], "INVALID_CONFIG", "version {invalid:?}");
        assert!(
            response["error"]["message"].as_str().unwrap().starts_with("agent.skills[0].version"),
            "version {invalid:?}: {response}"
        );
    }
    assert!(model.turns.try_recv().is_err(), "a rejected configuration never reaches the model");
    for relay in relays {
        assert!(relay.take().is_empty(), "a rejected configuration contacted a device");
    }

    // Agent path policy on the target denies the asset directory for reading
    // and writing. The version path already exists, so it is read directly
    // and nothing is moved; the policy does not apply to the Skill tool (SW-03).
    let call = "hot-target-path-deny";
    let mut hot_config = config.clone();
    hot_config["permission"]["device_paths"]["target"] = restricted_target_paths.clone();
    assert_eq!(engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":call,"input":{"kind":"message","text":"fixture request"},"config":hot_config,
    })).await, json!({"status":"accepted","request_id":call}));
    model.skill(call, "fixture-skill", "target").await;
    model.finish().await;
    let rows = wait_for_tool_run(&engine, &session, call).await;
    let hot = &rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call).unwrap().content;
    assert_eq!(hot["outcome"], "completed");
    assert_skill_result(hot, "target", &default_copy, body);
    assert_no_skill_record(hot, call);
    assert!(source_relay.take().is_empty());
    assert_eq!(count(&target_relay.take(), "asset.unpack"), 0);

    let mut write_denied = config.clone();
    write_denied["permission"]["device_paths"]["target"] = json!({
        "write": restricted_target_paths["write"].clone(),
        "read": {"deny": []},
    });
    let mut read_denied = config.clone();
    read_denied["permission"]["device_paths"]["target"] = json!({
        "write": {"allow": ["{workspace}"], "deny": []},
        "read": restricted_target_paths["read"].clone(),
    });
    let mut no_workspace = config.clone();
    no_workspace.as_object_mut().unwrap().remove("workspaces");
    let restricted_source_paths = json!({
        "write":{"allow":["{workspace}"],"deny":[]},
        "read":{"deny":[source_dir.join("refs")]},
    });
    let mut scan_config = config.clone();
    scan_config["permission"]["device_paths"]["source"] = restricted_source_paths.clone();
    // Include a no-follow capability control and then repeat with a source read deny.
    // Each case declares a version of its own, so its version path does not
    // exist yet and the whole directory has to be moved despite the policy.
    for (call, request_config, no_follow_unavailable, version) in [
        ("cold-write-deny", &write_denied, false, "cold-write"),
        ("cold-read-deny", &read_denied, false, "cold-read"),
        ("cold-no-workspace", &no_workspace, false, "cold-no-workspace"),
        ("asset-scan-without-read-deny", &config, true, "scan-plain"),
        ("asset-scan-with-read-deny", &scan_config, true, "scan-denied"),
    ] {
        source_relay.state.unsafe_scan.store(no_follow_unavailable, std::sync::atomic::Ordering::Release);
        let mut request_config = request_config.clone();
        request_config["agent"]["skills"][0]["version"] = json!(version);
        let session = engine.new_run(call, &request_config).await;
        model.skill(call, "fixture-skill", "target").await;
        model.finish().await;
        let rows = wait_for_tool_run(&engine, &session, call).await;
        let result = &fact(&rows, "tool.ended").content;
        assert_eq!(result["outcome"], "completed", "{call}: {result:?}");
        assert_skill_result(result, "target", &version_directory(&target_root, version), body);
        assert_no_skill_record(result, call);
        // One sync is one snapshot at the source and one chunked landing at the
        // target (DV-52); neither end is asked for a whole package. `take`
        // empties the log, so each relay is read once.
        let source_ops = source_relay.take();
        let target_ops = target_relay.take();
        assert_eq!(count(&source_ops, "asset.pack:begin"), 1, "{call}");
        assert_eq!(count(&target_ops, "asset.unpack:begin"), 1, "{call}");
        assert_eq!(count(&target_ops, "asset.unpack:commit"), 1, "{call}");
        assert_eq!(count(&source_ops, "asset.pack"), 0, "{call}");
        assert_eq!(count(&target_ops, "asset.unpack"), 0, "{call}");
        assert!(alternate_relay.take().is_empty(), "{call}");
        if call == "cold-no-workspace" {
            let view = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
            assert!(view["snapshot"]["agents"][0].get("workspace").is_none());
        }
    }
    source_relay.state.unsafe_scan.store(false, std::sync::atomic::Ordering::Release);

    // A version of its own, so the copy has to be moved and the pack is reached.
    let gate = Arc::new(Gate::default());
    *source_relay.state.pack_gate.lock().unwrap() = Some(gate.clone());
    let expired = engine.new_run("dispatch-deadline", &with_version(&config, Some("deadline"))).await;
    model.skill("dispatch-deadline", "fixture-skill", "target").await;
    timeout(WAIT, gate.arrived.notified()).await.unwrap();
    // The thing under test is the original three-second dispatch window.
    sleep(Duration::from_millis(3100)).await;
    let held = engine.database.query_row(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = 'm' AND expires_at > unixepoch('subsec'))",
        [&expired], |row| row.get::<_, bool>(0),
    ).unwrap();
    assert!(held, "the original Run must still hold its lease at the deadline");
    gate.resume.notify_one();
    model.finish().await;
    let expired = engine.wait_for(&expired, "run.ended", false).await;
    let expired_result = fact(&expired, "tool.ended");
    assert_eq!(expired_result.content["message"]["metadata"]["code"], "REQUEST_EXPIRED");
    // The source was reached (its snapshot's `begin` was held at the gate);
    // the target never was (DV-52).
    assert_eq!(count(&source_relay.take(), "asset.pack:begin"), 1);
    assert_eq!(count(&target_relay.take(), "asset.unpack:begin"), 0);
    assert_eq!(count(&target_relay.take(), "asset.unpack"), 0);
    assert!(!version_directory(&target_root, "deadline").exists(), "an expired dispatch publishes nothing");

    let mut denied_config = with_version(&config, Some("denied"));
    denied_config["permission"]["rules"] = json!([{"tools":"Skill","decision":"allow"},{"tools":"Skill","decision":"deny"}]);
    let denied = engine.new_run("deny-skill", &denied_config).await;
    model.skill("deny", "fixture-skill", "target").await;
    model.finish().await;
    let rows = engine.wait_for(&denied, "run.ended", false).await;
    assert_eq!(fact(&rows, "tool.ended").content["outcome"], "denied");
    assert!(!rows.iter().any(|row| matches!(row.kind.as_str(), "approval.started" | "tool.dispatched")));
    for relay in relays {
        assert!(relay.take().is_empty());
    }
    assert!(!version_directory(&target_root, "denied").exists(), "a denied Skill publishes nothing");

    // `ask` freezes the two Device bindings, the source directory and the
    // target's data root. Approving moves the directory once to its version
    // path; the same call again is still asked, and once approved reads the
    // existing version path without the source Device (SW-03, SW-04, PM-24).
    let mut ask_config = with_version(&config, Some("approved"));
    // SW-05: the workspace contains the target data root on both approval and cache hit.
    ask_config["workspaces"]["list"].as_array_mut().unwrap().push(json!({
        "id":"project", "device":"target", "path":root
    }));
    ask_config["permission"]["device_paths"]["target"] = restricted_target_paths;
    ask_config["permission"]["device_paths"]["source"] = restricted_source_paths;
    ask_config["permission"]["rules"] = json!([{"tools":"Skill","decision":"allow"},{"tools":"Skill","decision":"ask"}]);
    let approved_copy = version_directory(&target_root, "approved");
    let session = engine.new_run("approve-skill", &ask_config).await;
    model.skill("ask", "fixture-skill", "target").await;
    let rows = parked(&engine, &session).await;
    let start = &fact(&rows, "approval.started").content;
    assert_eq!(start["reason"]["verdict"], "ask");
    assert_eq!(start["reason"]["in_sandbox"], false);
    let approval = &start["action"];
    let evidence = &approval["device_directories"];
    assert_eq!(evidence["source"]["binding"]["runtime_instance_id"], source.runtime);
    assert_eq!(evidence["source"]["source"], json!(source_dir));
    assert_eq!(evidence["target"]["binding"]["runtime_instance_id"], target.runtime);
    // The version directory itself is derived from the declared version; the
    // approval freezes the data root it is published under.
    assert_eq!(evidence["target"]["asset_root"], json!(target_root));
    assert!(approval.get("resolved_paths").is_none());
    assert_eq!(count(&source_relay.take(), "asset.pack"), 0);
    assert_eq!(count(&target_relay.take(), "asset.unpack"), 0);
    assert!(alternate_relay.take().is_empty());
    assert!(!approved_copy.exists(), "nothing is published before the approval");
    let block_id = block(&rows);
    let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    model.finish().await;
    let ended = engine.wait_for(&session, "run.ended", false).await;
    let approved = &fact(&ended, "tool.ended").content;
    assert_eq!(approved["outcome"], "completed", "denial: {}", approved["deny_basis"]);
    assert_skill_result(approved, "target", &approved_copy, body);
    assert_no_skill_record(approved, "ask");
    assert_eq!(count(&source_relay.take(), "asset.pack:begin"), 1);
    let target_ops = target_relay.take();
    assert_eq!(count(&target_ops, "asset.unpack:begin"), 1);
    assert_eq!(count(&target_ops, "asset.unpack:commit"), 1);

    let first_approved_run = fact(&ended, "run.ended").run.clone();
    assert_eq!(engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"approve-cached","input":{"kind":"message","text":"fixture request"},"config":ask_config,
    })).await, json!({"status":"accepted","request_id":"approve-cached"}));
    model.skill("ask-cached", "fixture-skill", "target").await;
    let cached_block = timeout(WAIT, async {
        loop {
            let rows = engine.journal(&session);
            if let Some(start) = rows.iter().find(|row| row.kind == "approval.started" && row.run != first_approved_run) {
                return start.content["block_id"].as_str().unwrap().to_owned();
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    // The rule still asks before anything is read, existing copy or not.
    assert_eq!(count(&source_relay.take(), "asset.pack"), 0);
    assert_eq!(count(&target_relay.take(), "asset.unpack"), 0);
    assert_eq!(count(&target_relay.take(), "file.read"), 0);
    // An existing version path does not need the source Device.
    source_relay.state.offline.store(true, std::sync::atomic::Ordering::Release);
    let block_id = &cached_block;
    let (status, receipt) = engine.respond_to_approval(&session, block_id, "approved").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    model.finish().await;
    let rows = wait_for_tool_run(&engine, &session, "ask-cached").await;
    let cached = &rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == "ask-cached").unwrap().content;
    assert_eq!(cached["outcome"], "completed", "{cached}");
    assert_skill_result(cached, "target", &approved_copy, body);
    assert_no_skill_record(cached, "ask-cached");
    assert!(source_relay.take().is_empty(), "an existing version path is read without the source");
    assert_eq!(count(&target_relay.take(), "asset.unpack"), 0);

    // A version path that does not exist needs the source Device; when it is
    // unreachable this one call fails and keeps the Device error (SW-07).
    let offline = engine.new_run("uncached-offline-source", &with_version(&config, Some("offline"))).await;
    model.skill("offline", "fixture-skill", "target").await;
    model.finish().await;
    let ended = engine.wait_for(&offline, "run.ended", false).await;
    assert_eq!(fact(&ended, "tool.ended").content["outcome"], "failed");
    assert_eq!(fact(&ended, "tool.ended").content["message"]["metadata"]["code"], "DEVICE_UNREACHABLE");
    let target_ops = target_relay.take();
    // The copy is looked for on the target first; nothing is published or
    // read there once the source turns out to be unreachable.
    assert!(count(&target_ops, "file.stat") > 0, "{target_ops:?}");
    assert_eq!(count(&target_ops, "asset.unpack"), 0, "{target_ops:?}");
    assert_eq!(count(&target_ops, "file.read"), 0, "{target_ops:?}");
    assert!(!source_relay.take().is_empty());
    assert!(!version_directory(&target_root, "offline").exists());
    source_relay.state.offline.store(false, std::sync::atomic::Ordering::Release);
    // Every other skill and tool keeps working: the default version is still read.
    let recovered = engine.new_run("after-offline", &config).await;
    model.skill("after-offline", "fixture-skill", "target").await;
    model.finish().await;
    let rows = wait_for_tool_run(&engine, &recovered, "after-offline").await;
    let recovered = &rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == "after-offline").unwrap().content;
    assert_eq!(recovered["outcome"], "completed", "{recovered}");
    assert_skill_result(recovered, "target", &default_copy, body);
    assert_no_skill_record(recovered, "after-offline");
    assert!(source_relay.take().is_empty(), "the source is still offline and is not needed");
    let target_ops = target_relay.take();
    assert_eq!(count(&target_ops, "asset.unpack"), 0);
    assert_eq!(count(&target_ops, "file.read"), 1);
    assert!(alternate_relay.take().is_empty());

    // The same Device holds the skill: the original directory is read in
    // place and nothing is copied or recorded (SW-03).
    let direct = engine.new_run("same-device-skill", &no_workspace).await;
    model.skill("same-device", "fixture-skill", "source").await;
    model.finish().await;
    let ended = wait_for_tool_run(&engine, &direct, "same-device").await;
    let ended = fact(&ended, "tool.ended");
    assert_eq!(ended.content["outcome"], "completed");
    assert_skill_result(&ended.content, "source", &source_dir, body);
    assert_no_skill_record(&ended.content, "same-device");
    let source_ops = source_relay.take();
    assert_eq!(count(&source_ops, "file.read"), 1);
    assert!(source_ops.iter().all(|entry| !entry.operation.starts_with("asset.")));
    assert!(target_relay.take().is_empty());
    assert!(alternate_relay.take().is_empty());
    // Each version that was ever landed has exactly one directory, and nothing
    // else was created beside them: no copy ids and no staging leftovers.
    // `new` is there because its Device did publish before the receipt lost
    // its certainty. The expired, denied and unreachable calls published
    // nothing, so `deadline`, `denied` and `offline` are absent.
    for (data_root, versions) in [
        (&target_root, vec!["v-default", "v2", "cold-write", "cold-read", "cold-no-workspace", "scan-plain", "scan-denied", "approved", "new"]),
        (&alternate_root, vec!["v-default"]),
    ] {
        let mut published = fs::read_dir(data_root.join("assets/skills/fixture-skill"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        published.sort();
        let mut expected = versions.iter().map(|version| version.to_string()).collect::<Vec<_>>();
        expected.sort();
        assert_eq!(published, expected, "only declared versions are published under {}", data_root.display());
    }

    engine.stop().await;
    source.stop().await;
    target.stop().await;
    alternate.stop().await;
}
