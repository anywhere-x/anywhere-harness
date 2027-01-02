//! TL-19 / TL-20 on a real Engine: a model-issued `Read` against a remote
//! HTTP Device is paged at the source by the Runtime's character allowance.
//!
//! The Engine is the production binary (`ToolRecorder::dispatch` builds the
//! `DispatchFence` that carries the call's batch position, so this is the only
//! layer where the allowance actually reaches `Read`). The Device at the other
//! end is a scripted protocol loopback that records the `length` of every
//! `file.read` and counts every `file.stat` and `file.write`, so what the
//! Engine really asked the Device for is on record. Only synthetic fixture
//! files are read.
//!
//! This covers the remote Device arm of the story alongside the Runtime
//! recovery and local Device tests.
//! @scenario read-result-source-budget@8d081ff801313ea4

#![cfg(unix)]

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    fs,
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::STANDARD, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Method, Request, Response,
    body::{Bytes, Frame, Incoming},
    header::AUTHORIZATION,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use rand::rngs::OsRng;
use reqwest::Client;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{
    Oaep, RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePrivateKey, DecodePublicKey},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::mpsc,
    task::JoinSet,
    time::timeout,
};
use zeroize::Zeroizing;

const BUDGET: Duration = Duration::from_secs(30);
const PRODUCT: &str = "read-budget-fixture";
const MAIN: &str = "m";
const DEVICE_REF: &str = "read-budget-device";
const DEVICE_ID: &str = "read-budget-http-device";
const DEVICE_RUNTIME: &str = "read-budget-runtime";
const DEVICE_ROOT: &str = "/device-root";
const WORKSPACE: &str = "/workspace";
const DEVICE_TOKEN: &str = "fixture-only-read-budget-token";
const SENT_AT: &str = "2030-01-01T00:00:00Z";
/// At most three bytes on either side complete the boundary characters.
const READ_SLACK: u64 = 3;
/// A mixed-width UTF-8 unit: 3-byte CJK, 4-byte emoji, ASCII. Three repeats
/// are 15 characters / 36 bytes.
const SHORT: &str = "汉字😀x\n汉字😀x\n汉字😀x\n";
/// Three pages, with XML punctuation and a literal entity on the last page.
const LONG: &str = "汉字😀x\n汉字😀x\n汉字😀x\n汉字😀x\n汉字😀x\n汉字😀x\n汉字😀x\n汉字😀x\n汉字😀x\n汉字😀<a> & &lt;a&gt;\r\n";

/// What the Device was asked for, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Asked {
    operation: &'static str,
    offset: u64,
    length: u64,
}

#[derive(Default)]
struct Ledger {
    reads: Vec<Asked>,
    stats: usize,
    writes: usize,
}

/// The scripted remote Device. It serves only what a text read needs; any
/// other request is a fixture failure, not a silent answer.
struct Remote {
    url: String,
    ledger: Arc<Mutex<Ledger>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Remote {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let ledger = Arc::new(Mutex::new(Ledger::default()));
        let observed = ledger.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else { return };
                let observed = observed.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| respond(request, observed.clone()));
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { url, ledger, task }
    }

    fn take(&self) -> Ledger {
        std::mem::take(&mut *self.ledger.lock().unwrap())
    }
}

/// The two synthetic sources, by the path the Engine resolves them to.
fn source(path: &str) -> &'static str {
    match path {
        "/workspace/short.txt" => SHORT,
        "/workspace/long.txt" => LONG,
        other => panic!("unexpected fixture path {other}"),
    }
}

async fn respond(
    request: Request<Incoming>,
    ledger: Arc<Mutex<Ledger>>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let mut identity = json!({"protocol_version":protocol_version(),"device_id":DEVICE_ID,"runtime_instance_id":DEVICE_RUNTIME});
    if request.method() == Method::GET {
        assert_eq!(request.uri().path(), "/v1/device/identity");
        return Ok(response(identity));
    }
    assert_eq!(request.uri().path(), "/v1/device");
    assert_eq!(
        request.headers()[AUTHORIZATION].to_str().unwrap(),
        format!("Bearer {DEVICE_TOKEN}")
    );
    let raw = request.into_body().collect().await.unwrap().to_bytes();
    let wire: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(wire["protocol_version"], protocol_version());
    assert_eq!(wire["device_id"], DEVICE_ID);
    let operation = wire["operation"].as_str().unwrap();
    let params = &wire["params"];
    let mut receipt = json!({"device_id":DEVICE_ID,"runtime_instance_id":DEVICE_RUNTIME,"request_id":wire["request_id"],
        "operation":operation,"request_fingerprint":request_fingerprint(&wire),"state":"completed",
        "result_certainty":"known"});
    let result = if operation == "capabilities" {
        assert_eq!(params, &json!({}));
        identity.as_object_mut().unwrap().extend(json!({
            "os":"posix", "arch":"fixture", "runtime_version":"11.0.0",
            "shell":"", "shell_syntax":"",
            "directory_status":{"home":"missing", "tmp":"missing", "desktop":"missing", "downloads":"missing",
                "documents":"missing", "pictures":"missing", "music":"missing", "movies":"missing"},
            "directories":{},
            "scan_no_follow_symlinks":true,"request_dedupe":false,"file_create_new":true,"sandbox":"none","sandbox_reason":"fixture",
            "admission_clock":{"domain":"device_runtime_monotonic", "clock_id":"read-budget-clock", "sample_id":"read-budget-sample",
                "runtime_instance_id":DEVICE_RUNTIME, "probe_request_id":wire["request_id"], "device_sent_at":SENT_AT,
                "sample_expires_at":"2030-01-01T00:05:30.000Z", "precision_ms":1,"max_rate_error_ppm":1000,
                "default_admission_horizon_ms":30000, "max_admission_horizon_ms":300000}
        }).as_object().unwrap().clone());
        identity
    } else {
        assert_eq!(wire["runtime_instance_id"], DEVICE_RUNTIME);
        assert_eq!(wire["admission_clock_id"], "read-budget-clock");
        assert_eq!(wire["admission_sample_id"], "read-budget-sample");
        assert_eq!(params["root"], DEVICE_ROOT);
        let path = params["path"].as_str().unwrap();
        let body = source(path);
        match operation {
            "file.stat" => {
                ledger.lock().unwrap().stats += 1;
                json!({"exists":true,"resolved_path":path,"type":"file","size":body.len(),"modified_at":SENT_AT})
            }
            "file.read" => {
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                ledger.lock().unwrap().reads.push(Asked { operation: "file.read", offset, length });
                let bytes = body.as_bytes();
                let slice = &bytes[(offset.min(bytes.len() as u64) as usize)..((offset + length).min(bytes.len() as u64) as usize)];
                json!({"delivery":"inline","modified_at":"2030-01-01T00:00:00.000Z","data_b64":STANDARD.encode(slice),"offset":offset,"size":bytes.len(),
                    "byte_length":slice.len(),"next_offset":offset + slice.len() as u64,"eof":offset + slice.len() as u64 >= bytes.len() as u64})
            }
            "file.write" => {
                ledger.lock().unwrap().writes += 1;
                panic!("a paged read never writes to the Device");
            }
            other => panic!("unexpected fixture operation {other}"),
        }
    };
    receipt["result"] = result;
    Ok(response(receipt))
}

fn response(value: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .header("content-type", "application/json; charset=utf-8")
        .body(Full::new(Bytes::from(value.to_string())))
        .unwrap()
}

/// The protocol version the shipped contract states: what a well-formed peer announces.
fn protocol_version() -> Value {
    serde_json::from_str::<Value>(include_str!(
        "../../../../device-protocol/contracts/manifest.json"
    ))
    .unwrap()["protocol_version"]
        .clone()
}

/// The Engine signs command receipts over this exact projection
/// (`device_tools::http::fingerprint`): nine request fields plus the
/// authorization identity, digested with the incremental JCS variant below.
/// `device_tools` is private to the Engine binary, so a process test cannot
/// call it; this is the same replica the other process fixtures use.
fn request_fingerprint(request: &Value) -> String {
    const MAX_SAFE_INTEGER: u64 = (1u64 << 53) - 1;
    fn append_jcs(value: &Value, digest: &mut Sha256) {
        match value {
            Value::Null => digest.update(b"null"),
            Value::Bool(true) => digest.update(b"true"),
            Value::Bool(false) => digest.update(b"false"),
            Value::String(text) => digest.update(serde_json::to_string(text).unwrap().as_bytes()),
            Value::Number(number) => digest.update(
                number
                    .as_u64()
                    .filter(|n| *n <= MAX_SAFE_INTEGER)
                    .unwrap_or_else(|| panic!("fingerprint numbers are safe integers"))
                    .to_string()
                    .as_bytes(),
            ),
            Value::Object(fields) => {
                let mut fields: Vec<_> = fields.iter().collect();
                fields.sort_by(|(left, _), (right, _)| {
                    left.encode_utf16().cmp(right.encode_utf16())
                });
                digest.update(b"{");
                for (index, (name, value)) in fields.into_iter().enumerate() {
                    if index != 0 {
                        digest.update(b",");
                    }
                    digest.update(serde_json::to_string(name).unwrap().as_bytes());
                    digest.update(b":");
                    append_jcs(value, digest);
                }
                digest.update(b"}");
            }
            Value::Array(items) => {
                digest.update(b"[");
                for (index, item) in items.iter().enumerate() {
                    if index != 0 {
                        digest.update(b",");
                    }
                    append_jcs(item, digest);
                }
                digest.update(b"]");
            }
        }
    }

    let mut projection = BTreeMap::new();
    for field in [
        "protocol_version",
        "device_id",
        "runtime_instance_id",
        "request_id",
        "operation",
        "params",
        "admission_clock_id",
        "admission_sample_id",
        "admission_deadline_at",
    ] {
        projection.insert(field.to_owned(), request[field].clone());
    }
    let source = &request["authorization"]["auth_context"];
    let mut auth_identity = BTreeMap::new();
    for field in [
        "kind",
        "product_id",
        "session_id",
        "agent_id",
        "authorization_context_id",
    ] {
        auth_identity.insert(field.to_owned(), source[field].clone());
    }
    projection.insert("auth_identity".to_owned(), Value::Object(auth_identity.into_iter().collect()));
    let projection = Value::Object(projection.into_iter().collect());
    let mut digest = Sha256::new();
    append_jcs(&projection, &mut digest);
    format!("{:x}", digest.finalize())
}

struct Engine {
    process: Child,
    url: String,
    token: String,
    transport: RsaPublicKey,
    db: Connection,
    _dir: TempDir,
}

impl Engine {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("read-budget.db");
        let config = dir.path().join("engine.json");
        // The master keyring is required: the Device token arrives as a
        // transport envelope and is re-sealed under this key on intake.
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${READ_BUDGET_FIXTURE_MASTER}"}]}},
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut process = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear()
            .env("READ_BUDGET_FIXTURE_MASTER", master.as_str())
            .current_dir(dir.path())
            .arg("--config")
            .arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let announced = line(&mut process).await;
        let url = announced.trim_end().strip_prefix("Engine started: ").expect("Engine listener").to_owned();
        let client = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
        // One registration yields both the product's signing key and the
        // Engine's transport public key (the latter seals the Device token).
        let registered: Value = client.post(format!("{url}/v1/products"))
            .json(&json!({"name":"Read budget fixture","product_id":PRODUCT}))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(registered["product_id"], PRODUCT);
        let token = sign(registered["private_key_pem"].as_str().unwrap());
        let transport = RsaPublicKey::from_public_key_pem(
            registered["transport_public_key_pem"].as_str().unwrap(),
        )
        .unwrap();
        let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        Self { process, url, token, transport, db, _dir: dir }
    }

    /// CF-17 `$enc` envelope for the Device token carried in the message body.
    fn seal_token(&self, token: &str) -> Value {
        const MAGIC: &[u8] = b"AH2\0";
        let session_key = Zeroizing::new(rand::random::<[u8; 32]>());
        let nonce: [u8; 12] = rand::random();
        let wrapped = self
            .transport
            .encrypt(&mut OsRng, Oaep::new::<Sha256>(), session_key.as_slice())
            .unwrap();
        let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, session_key.as_slice()).unwrap());
        let mut ciphertext = Zeroizing::new(token.as_bytes().to_vec());
        aes.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(MAGIC), &mut *ciphertext)
            .unwrap();
        let mut wire = MAGIC.to_vec();
        wire.extend(wrapped);
        wire.extend(nonce);
        wire.extend(ciphertext.iter());
        json!({"$enc":URL_SAFE_NO_PAD.encode(wire)})
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let client = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
        let response = client.post(format!("{}{path}", self.url))
            .bearer_auth(&self.token)
            .json(&body)
            .send().await.unwrap();
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        assert!(status.is_success(), "{path}: {status} {:?}", body["error"]);
        body
    }

    async fn send(&self, case: &str, config: Value) -> String {
        let created = self.post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":case})).await;
        let session = created["session_id"].as_str().unwrap().to_owned();
        let receipt = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"initial",
            "input":{"kind":"message","text":"fixture read request"},"config":config,
        })).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":"initial"}));
        session
    }

    fn journal(&self, session: &str) -> Vec<Fact> {
        self.db
            .prepare_cached(
                "SELECT seq, type, content FROM journal WHERE session_id=?1 AND agent_id=?2 ORDER BY seq",
            )
            .unwrap()
            .query_map([session, MAIN], |row| {
                let content: String = row.get(2)?;
                // `seq` is selected only to order the rows; it is not read.
                Ok(Fact { kind: row.get(1)?, content: serde_json::from_str(&content).unwrap() })
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    async fn stop(mut self) {
        self.process.stdin.take().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(BUDGET, self.process.wait()).await.unwrap().unwrap().success());
    }
}

async fn line(process: &mut Child) -> String {
    let mut value = String::new();
    let count = timeout(BUDGET, BufReader::new(process.stdout.take().unwrap()).read_line(&mut value))
        .await.unwrap().unwrap();
    assert!(count != 0, "fixture child exited before publishing its listener");
    value
}

/// Sign the Engine-issued product key into the bearer the fixture posts with.
fn sign(private_key_pem: &str) -> String {
    let key = RsaPrivateKey::from_pkcs8_pem(private_key_pem).unwrap();
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
        "product_auth_version":"1","product_key_version":"1"
    }).to_string());
    let public = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(key).sign(public.as_bytes());
    format!("{public}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

struct Fact {
    kind: String,
    content: Value,
}

/// One persisted `tool.ended` row, by call id.
fn ended<'a>(rows: &'a [Fact], call: &str) -> &'a Fact {
    rows.iter()
        .find(|row| row.kind == "tool.ended" && row.content["call_id"] == call)
        .unwrap_or_else(|| panic!("no tool.ended for `{call}`"))
}

async fn eventually<T>(description: &str, mut read: impl FnMut() -> Option<T>) -> T {
    timeout(BUDGET, async {
        loop {
            if let Some(value) = read() {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing persisted {description}"))
}

struct Responses {
    url: String,
    turns: mpsc::Receiver<Turn>,
    _server: JoinSet<()>,
}

struct Turn {
    request: Value,
    reply: mpsc::Sender<String>,
    /// The next `output_index` a tool call in this answer takes. Tool calls of
    /// one answer are ordered by `output_index`, so each must take a new one.
    index: u64,
    /// The whole answer, sent as one frame when it is finished. The reply
    /// channel holds a few frames and nothing reads it until the Engine has
    /// the response headers, so one frame per event would fill it.
    script: String,
}

impl Responses {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (sender, turns) = mpsc::channel(16);
        let mut server = JoinSet::new();
        server.spawn(async move {
            let mut requests = JoinSet::new();
            loop {
                tokio::select! {
                    socket = listener.accept() => {
                        let (socket, _) = socket.unwrap();
                        let sender = sender.clone();
                        requests.spawn(async move {
                            let result = http1::Builder::new().keep_alive(false).serve_connection(
                                TokioIo::new(socket), service_fn(move |request| capture(request, sender.clone())),
                            ).await;
                            if let Err(error) = result {
                                assert!(error.is_incomplete_message(), "Responses mock HTTP: {error}");
                            }
                        });
                    }
                    complete = requests.join_next(), if !requests.is_empty() => {
                        complete.unwrap().unwrap();
                    }
                }
            }
        });
        Self { url, turns, _server: server }
    }

    fn model(&self, id: &str, name: &str) -> Value {
        json!({"id":id,"provider":"openai-responses","name":name,"base_url":self.url,"timeout_s":60,"max_retries":0})
    }

    async fn next(&mut self) -> Turn {
        timeout(BUDGET, self.turns.recv()).await.expect("Responses request").expect("live mock")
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
        .send(Turn { request: serde_json::from_slice(&body).unwrap(), reply, index: 0, script: String::new() })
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

fn event(kind: &str, mut payload: Value) -> String {
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}

fn model_tool_result(request: &Value, call_id: &str) -> String {
    request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .expect("model tool result")
        .to_owned()
}

/// Read the quoted page and the reminders that follow it in the model output.
/// The fixture text contains no characters escaped by the model adapter.
fn shown(request: &Value, call_id: &str) -> (String, Vec<String>) {
    let output = model_tool_result(request, call_id);
    let (text, tail) = output
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
        .and_then(|rest| rest.split_once("</tool-result>"))
        .unwrap_or_else(|| panic!("malformed tool result for `{call_id}`: {output}"));
    assert!(tail.is_empty() || tail.starts_with("\n\n<system-reminder"));
    let reminders = tail.trim_start().split("\n\n")
        .filter(|part| !part.is_empty())
        .map(|part| {
            assert!(part.starts_with("<system-reminder") && part.ends_with("</system-reminder>"));
            part.to_owned()
        })
        .collect();
    (text.to_owned(), reminders)
}

/// The continuation the producer declared to the model, read from the range
/// reminder text the model actually sees: `Continue with "range": "bytes=N-".` while
/// content remains. At the end of the file the reminder says so instead and
/// carries no position; callers branch on the flag and ignore the number.
fn declared_continuation(reminders: &[String], call: &str) -> (u64, bool) {
    let range = reminders
        .iter()
        .find(|reminder| reminder.starts_with("<system-reminder kind=\"file_read_range\""))
        .unwrap_or_else(|| panic!("no file_read_range reminder shown for `{call}`: {reminders:?}"));
    if let Some((_, tail)) = range.rsplit_once("Continue with \"range\": \"bytes=") {
        let digits: String = tail.chars().take_while(char::is_ascii_digit).collect();
        (digits.parse().unwrap(), false)
    } else if range.contains("End of file reached.") {
        (0, true)
    } else {
        panic!("range reminder declares no continuation for `{call}`: {range}")
    }
}

impl Turn {
    /// Queue one `Read` under an explicit call id.
    fn read_as(mut self, call: &str, path: &str, offset: Option<u64>) -> Self {
        let mut arguments = json!({"path": path});
        if let Some(offset) = offset {
            arguments["range"] = json!(format!("bytes={offset}-"));
        }
        self.queue(call, "Read", &arguments);
        self
    }

    fn queue(&mut self, call: &str, name: &str, arguments: &Value) {
        self.script.push_str(&event(
            "response.output_item.done",
            json!({"output_index":self.index,"item":{
                "type":"function_call","call_id":call,"name":name,"arguments":arguments.to_string(),
            }}),
        ));
        self.index += 1;
    }

    /// Send the whole answer: every queued call, then the completion.
    fn finish(self) {
        let mut script = self.script;
        script.push_str(&event("response.completed", json!({"response":{"status":"completed"}})));
        self.reply.try_send(script).unwrap();
    }
}

/// The run configuration: one remote HTTP Device and a fixed character
/// allowance, so the page arithmetic below is exact.
fn config(mut model: Value, remote_url: &str, sealed: Value, batch_tokens: u64) -> Value {
    model["context_window_tokens"] = json!(1_000_000);
    json!({
        "agent":{"name":MAIN,"model_policy":{"model_id":model["id"]},"tools":["Read"],
            "context":{"tool_result_limit":6,"tool_result_batch_limit":batch_tokens}},
        "models":[model],
        "devices":{"list":[{"id":DEVICE_REF,"type":"http","device_id":DEVICE_ID,"root":DEVICE_ROOT,
            "base_url":remote_url,"token":sealed}]},
        "workspaces":{"active":"work","list":[{"id":"work","device":DEVICE_REF,"path":WORKSPACE}]},
        "permission":{"presence":"unattended","attitude":"proceed","description":"isolated read-budget fixture",
            "paths":{"write":{"allow":["{workspace}"]}}},
    })
}

/// The `file_read_range` facts of one persisted `tool.ended`.
fn range(row: &Fact) -> (u64, u64, u64, bool) {
    let payload = &row.content["message"]["system_reminders"][0]["payload"];
    let (Some(offset), Some(size), Some(next), Some(eof)) = (
        payload["offset"].as_u64(),
        payload["size"].as_u64(),
        payload["next_offset"].as_u64(),
        payload["eof"].as_bool(),
    ) else {
        panic!("file_read_range payload is {payload:?}");
    };
    (offset, size, next, eof)
}

#[tokio::test]
async fn a_single_read_pages_by_the_character_allowance_and_is_source_bounded() {
    let remote = Remote::start().await;
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let session = engine
        .send(
            "single-read",
            config(model.model("single-parent", "single-parent"), &remote.url, engine.seal_token(DEVICE_TOKEN), 24),
        )
        .await;

    // Turn 1: one Read of the long file. Its share is the single limit, 6
    // tokens = 24 characters, far below the file size. Every later turn
    // continues from the previous page's own declared next_offset.
    //
    // While paging, only what the model was shown drives the loop: the
    // `tool.ended` rows are held for the step's closing commit and are not
    // readable yet. Every journal assertion waits for the run to end.
    let turn = model.next().await;
    let read = turn.request["tools"].as_array().unwrap().iter().find(|tool| tool["name"] == "Read").unwrap();
    let range_schema = &read["parameters"]["properties"]["range"];
    let help = range_schema["description"].as_str().unwrap();
    for example in ["100-200", "100,200", "100,$", "-100", "bytes=0-99", "bytes=100-"] {
        assert!(help.contains(example), "missing {example} in {help}");
    }
    assert!(range_schema["pattern"].is_string());
    turn.read_as("read-0", "long.txt", None).finish();
    let mut text = String::new();
    let mut next = 0u64;
    let mut pages = 0usize;
    loop {
        // The answer to `read-{pages}` arrives in this turn.
        let turn = model.next().await;
        let call = format!("read-{pages}");
        let (page, reminders) = shown(&turn.request, &call);
        assert!(page.chars().count() <= 24, "call {call}: at most the allowance, got {}", page.chars().count());
        text.push_str(&page);
        pages += 1;
        // The continuation is the producer's own declaration in the range
        // reminder the model sees, never the requested length.
        let (declared, eof) = declared_continuation(&reminders, &call);
        if eof {
            // Close the answer cleanly so the step ends with the last page.
            turn.finish();
            break;
        }
        assert!(declared > next, "call {call}: a non-zero allowance always advances");
        next = declared;
        assert!(pages < 8, "the fixture file is far shorter than this");
        turn.read_as(&format!("read-{pages}"), "long.txt", Some(next)).finish();
    }
    assert_eq!(text, LONG, "pages reassemble the original");
    assert_eq!(pages, 3, "the final page carries the reserved characters and literal entity verbatim");

    // The run is over once the last page was read: the model answered with
    // no further call, so the step closes and every tool.ended is committed.
    let rows = eventually("run ended", || {
        let rows = engine.journal(&session);
        rows.iter().any(|row| row.kind == "run.ended").then_some(rows)
    })
    .await;

    // Every page was declared source-bounded, carried only the range
    // reminder (no offload reminder, ever), and its persisted range chains
    // page to page: the continuation is exactly where the shown bytes end.
    let ended_rows: Vec<(String, &Fact)> = rows
        .iter()
        .filter(|row| row.kind == "tool.ended")
        .map(|row| (row.content["call_id"].as_str().unwrap().to_owned(), row))
        .collect();
    assert_eq!(ended_rows.len(), 3);
    let mut offset = 0u64;
    for (index, (call, row)) in ended_rows.iter().enumerate() {
        assert_eq!(call, &format!("read-{index}"), "the calls ended in declaration order");
        assert_eq!(row.content["text_result_policy"], "source_bounded", "{call}");
        assert_eq!(row.content["outcome"], "completed", "{call}");
        let reminders = row.content["message"]["system_reminders"].as_array().unwrap();
        assert_eq!(reminders.len(), 1, "the range reminder only, never an offload reminder");
        assert_eq!(reminders[0]["kind"], "file_read_range", "{call}");
        let (page_offset, size, declared, eof) = range(row);
        assert_eq!(page_offset, offset, "{call} starts where the previous page ended");
        assert_eq!(declared, offset + size, "{call}: the continuation is exactly where the shown bytes end");
        assert_eq!(row.content["message"]["content"].as_str().unwrap().len() as u64, size, "{call}: the declared size is the UTF-8 length of the page");
        assert_eq!(eof, index + 1 == ended_rows.len(), "{call}: only the last page declares the end");
        offset = declared;
    }
    assert_eq!(offset, LONG.len() as u64, "the last page ends exactly at the file's end");
    // The Device was asked for exactly the allowance's bytes plus the slack
    // at both edges, with no lookbehind at the start of the file.
    let ledger = remote.take();
    assert_eq!(ledger.writes, 0, "a paged read never writes to the Device, so no offload copy exists");
    assert_eq!(
        ledger.reads,
        vec![
            Asked { operation: "file.read", offset: 0, length: 24 * 4 + READ_SLACK },
            Asked { operation: "file.read", offset: 59 - READ_SLACK, length: 24 * 4 + 2 * READ_SLACK },
            Asked { operation: "file.read", offset: 118 - READ_SLACK, length: 24 * 4 + 2 * READ_SLACK },
        ],
    );
    engine.stop().await;
}

#[tokio::test]
async fn a_batch_shares_its_allowance_in_declaration_order_and_a_spent_share_reads_no_byte() {
    let remote = Remote::start().await;
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    // 4 batch tokens = 16 characters over five calls: four shares of four
    // characters and one share of zero. The single limit (6 tokens) is not
    // the binding constraint.
    let session = engine
        .send(
            "batch-read",
            config(model.model("batch-parent", "batch-parent"), &remote.url, engine.seal_token(DEVICE_TOKEN), 4),
        )
        .await;

    // One answer declares five Reads. Calls 0..=3 read the short file from
    // its start; call 4 is the spent share.
    model
        .next()
        .await
        .read_as("share-0", "short.txt", Some(0))
        .read_as("share-1", "short.txt", Some(0))
        .read_as("share-2", "short.txt", Some(0))
        .read_as("share-3", "short.txt", Some(0))
        .read_as("share-4", "short.txt", Some(0))
        .finish();
    let turn = model.next().await;
    // Keep what the model was shown, then close the answer so the step ends
    // and every tool.ended is committed.
    let request = turn.request.clone();
    turn.finish();
    eventually("run ended", || {
        let rows = engine.journal(&session);
        rows.iter().any(|row| row.kind == "run.ended").then_some(())
    })
    .await;
    let rows = engine.journal(&session);
    let ended_rows: Vec<&Fact> = rows.iter().filter(|row| row.kind == "tool.ended").collect();
    assert_eq!(ended_rows.len(), 5, "one result per declared call");

    // Calls 0..=3 each carried four whole characters: the same first page,
    // because each starts at offset 0 and each gets the same share. The model
    // was shown the page and the range reminder that continues it.
    for call in ["share-0", "share-1", "share-2", "share-3"] {
        let (page, reminders) = shown(&request, call);
        assert_eq!(page, "汉字😀x", "{call}: four whole characters");
        assert_eq!(page.chars().count(), 4);
        assert_eq!(reminders.len(), 1, "{call}: the range reminder only: {reminders:?}");
        assert_eq!(declared_continuation(&reminders, call), (11, false), "{call}: the model is told to continue at 11");
        let row = ended(&rows, call);
        assert_eq!(row.content["text_result_policy"], "source_bounded", "{call}");
        assert_eq!(row.content["outcome"], "completed", "{call}");
        assert_eq!(range(row), (0, 11, 11, false), "{call}: 11 bytes, the end is not reached");
    }
    // The spent share: no text, the position does not move, the end is
    // declared from the Device's own fresh size, and a budget reminder says
    // so. It is source-bounded like every other share, so the Runtime never
    // trims or copies it.
    {
        let call = "share-4";
        let (page, reminders) = shown(&request, call);
        assert_eq!(page, "", "the spent share returns no text");
        let kinds: Vec<_> = reminders
            .iter()
            .map(|reminder| reminder.split('"').nth(1).expect("kind attribute"))
            .collect();
        assert_eq!(
            kinds,
            ["file_read_range", "read_budget_exhausted"],
            "{call}: {reminders:?}"
        );
        assert!(reminders[1].contains("Result budget exhausted. No read position advanced."), "{}", reminders[1]);
        let row = ended(&rows, call);
        assert_eq!(row.content["text_result_policy"], "source_bounded", "{call}");
        assert_eq!(row.content["outcome"], "completed", "{call}");
        assert_eq!(row.content["message"]["content"], "", "{call}: no text is persisted either");
        let persisted = row.content["message"]["system_reminders"].as_array().unwrap();
        assert_eq!(
            persisted.iter().map(|reminder| reminder["kind"].as_str().unwrap()).collect::<Vec<_>>(),
            ["file_read_range", "read_budget_exhausted"],
            "{call}"
        );
        assert_eq!(range(row), (0, 0, 0, false), "{call}: nothing advances, content remains");
        assert_eq!(persisted[1]["payload"]["next_offset"], 0);
        assert_eq!(persisted[1]["payload"]["eof"], false);
    }
    // Exactly four file.read went to the Device, each bounded to its share
    // plus the slack; the spent share asked for no byte at all.
    let ledger = remote.take();
    assert_eq!(ledger.writes, 0, "no offload copy is written for any share");
    assert_eq!(
        ledger.reads,
        vec![
            Asked { operation: "file.read", offset: 0, length: 4 * 4 + READ_SLACK },
            Asked { operation: "file.read", offset: 0, length: 4 * 4 + READ_SLACK },
            Asked { operation: "file.read", offset: 0, length: 4 * 4 + READ_SLACK },
            Asked { operation: "file.read", offset: 0, length: 4 * 4 + READ_SLACK },
        ],
        "the spent share never appears here: it asked for a size instead"
    );
    // Each of the five calls asked for the file's size while preparing, and
    // the spent share asked once more at execution time for its fresh size.
    assert_eq!(ledger.stats, 6, "one stat per prepare, plus the spent share's fresh size");
    engine.stop().await;
}
