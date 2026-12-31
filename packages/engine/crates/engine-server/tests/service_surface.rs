// @proves SK-10
// @scenario sdk-error-catalog@2603ba1c3961ee49
// @scenario device-entry-addressing@fedec4b15af31add
// @scenario sdk-entry@04efaec07c7e23c7
// @scenario sdk-request-idempotent@cfe6e3c54b2034f7
// @scenario auth-failures@74d4c20ff458e1b3
//! The error-code catalog is closed in both directions against the real engine
//! surface: every code the implementation emits on the probed product surface
//! must be in the catalog (no unregistered code may appear), and every code in
//! the catalog must be provokable on the implementation (no dead catalog
//! entry). SK-10's upper-bound rejection reuses the catalog's own
//! `INVALID_ARGUMENT` instead of inventing one.
//!
//! The static table below is generated from the machine contract
//! `semantic/specs/05-sdk/contracts/openapi.json` (`x-errors.catalog`, 38
//! codes); edit both sides together.
//!
//! Two catalog codes have no HTTP provocation in this harness and are
//! pinned on an explicit remainder list instead (each with its reason):
//! - `DEVICE_TLS_VERIFICATION_FAILED`: provoking it needs a TLS server that
//!   presents an untrusted certificate; no such fixture exists in this crate;
//! - `MODEL_CONFIG_REQUIRED`: no Engine path raises it. A message submitted
//!   without any configuration is accepted and then rejected at the execution
//!   point as `INVALID_CONFIG` (the journal probe asserts that), so there is
//!   no response to provoke until the catalogue row and the implementation agree.
//!
//! `ENGINE_UNAVAILABLE` is provoked over HTTP by a real Store fault: with the
//! `products` table renamed out of the way, `product_auth_snapshot` fails and
//! the Engine answers the device entry with its own unavailability (A13/A14),
//! never the Device's. The drain window itself still cannot be entered
//! deterministically over HTTP.
//!
//! Known implementation deviations from the catalog's status column (codes
//! asserted without their status, reported separately): `AGENT_NOT_FOUND`,
//! `RUN_NOT_FOUND` answer 404 where
//! the catalog says 400, and `REQUEST_CONFLICT` answers 409 on legacy routes
//! where the catalog says 400.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    collections::{BTreeMap, HashSet},
    convert::Infallible,
    fs,
    process::Stdio,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use http_body_util::{BodyExt, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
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
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

const BUDGET: Duration = Duration::from_secs(60);
const OWNER: &str = "surface-owner";
const OTHER: &str = "surface-other";
const MAIN: &str = "m";

/// The closed catalog: (code, HTTP status), from
/// `semantic/specs/05-sdk/contracts/openapi.json` `x-errors.catalog`.
const CATALOG: [(&str, u16); 38] = [
    ("FORBIDDEN", 403),
    ("UNAUTHORIZED", 401),
    ("INVALID_ARGUMENT", 400),
    ("INVALID_BACKGROUND", 400),
    ("INVALID_CONFIG", 400),
    ("AGENT_NOT_FOUND", 400),
    ("STORAGE_CORRUPTED", 500),
    ("JOURNAL_FORMAT_UNSUPPORTED", 500),
    ("RUN_NOT_FOUND", 400),
    ("SESSION_NOT_FOUND", 400),
    ("REQUEST_CONFLICT", 400),
    ("BLOCK_NOT_FOUND", 400),
    ("INPUT_NOT_FOUND", 400),
    ("AGENT_BUSY", 400),
    ("NOT_A_SUBAGENT", 400),
    ("ARCHIVE_DELETE_DISABLED", 403),
    ("SESSION_NOT_ARCHIVED", 400),
    ("ARCHIVE_BLOCKED", 400),
    ("CONTEXT_TOO_LARGE", 400),
    ("PAYLOAD_TOO_LARGE", 413),
    ("RESOURCE_EXHAUSTED", 503),
    ("NOT_FOUND", 404),
    ("ENGINE_UNAVAILABLE", 503),
    ("RESULT_UNKNOWN", 503),
    ("DEVICE_UNAVAILABLE", 503),
    ("DEVICE_NOT_FOUND", 400),
    ("DEVICE_UNSUPPORTED", 400),
    ("PATH_NOT_FOUND", 400),
    ("PATH_EXISTS", 400),
    ("NOT_A_FILE", 400),
    ("NOT_A_DIRECTORY", 400),
    ("FILE_CONFLICT", 400),
    ("PROCESS_NOT_FOUND", 400),
    ("PROCESS_LOG_UNAVAILABLE", 400),
    ("DEVICE_UNREACHABLE", 400),
    ("DEVICE_TLS_VERIFICATION_FAILED", 400),
    ("MODEL_CONFIG_REQUIRED", 400),
    ("SESSION_ARCHIVED", 400),
];

/// Catalog codes without an HTTP provocation in this harness; see the module
/// comment. The list itself is pinned: removing a code from the catalog or
/// adding one must touch this test.
const REMAINDER: [&str; 2] =
    ["DEVICE_TLS_VERIFICATION_FAILED", "MODEL_CONFIG_REQUIRED"];

fn config(base_url: &str, name: &str) -> Value {
    json!({
        "agent":{"name":MAIN,"model_policy":{"model_id":"fixture"}},
        "models":[{"id":"fixture","provider":"openai-responses","name":name,
            "base_url":base_url,"timeout_s":60,"max_retries":0,"input_types":["text/plain","image/png"]}],
        "permission":{"preset":"readonly"},
    })
}

struct Engine {
    _dir: TempDir,
    child: Child,
    url: String,
    client: Client,
    keys: BTreeMap<String, RsaPrivateKey>,
    transport: RsaPublicKey,
    db_path: std::path::PathBuf,
    workspace: std::path::PathBuf,
    model: MockModel,
    /// Model turns withheld on purpose so their Runs stay in flight.
    held: Vec<Turn>,
}

impl Engine {
    async fn start(allow_archive_delete: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("surface.db");
        let workspace_root = dir.path().join("workspace");
        fs::create_dir(&workspace_root).unwrap();
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let config = dir.path().join("engine.json");
        let profile_dir = dir.path().join("profile");
        fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "local_devices":"allow","allow_archive_delete":allow_archive_delete,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${SURFACE_FIXTURE_MASTER}"}]},
                "local_runtime":{"profile_dir":profile_dir,
                    "device_executable":fixture_device_binary::device_binary(),"scope":{
                    "operations":["capabilities","file.stat","file.list","file.read",
                        "file.write","file.mkdir","file.delete","file.move","exec",
                        "process.status","process.log","process.wait","process.terminate"],
                    "read_roots":[workspace_root],"write_roots":[workspace_root],"deny_roots":[],"allow_unsandboxed":false}}},
            "components":{
                "store":{"type":"sqlite","config":{"path":database}},
                "message_bus":{"type":"in_process"},
            },
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment())
            .env("TEMP", dir.path()).env("TMP", dir.path()).env("USERPROFILE", dir.path())
            .env("SURFACE_FIXTURE_MASTER", master.as_str())
            .current_dir(dir.path())
            .arg("--config")
            .arg(config)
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
            BufReader::new(child.stdout.take().unwrap()).read_line(&mut announced),
        )
        .await
        .unwrap()
        .unwrap();
        let url = announced
            .trim_end()
            .strip_prefix("Engine started: ")
            .expect("Engine listener announcement")
            .to_owned();
        let client = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
        let registration: Value = client
            .post(format!("{url}/v1/products"))
            .json(&json!({"product_id":OWNER,"name":"Surface fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let other: Value = client
            .post(format!("{url}/v1/products"))
            .json(&json!({"product_id":OTHER,"name":"Surface other"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let transport_pem = registration["transport_public_key_pem"].as_str().unwrap().to_owned();
        let mut keys = BTreeMap::new();
        for (product, registered) in [(OWNER, registration), (OTHER, other)] {
            assert_eq!(registered["product_id"], product);
            keys.insert(
                product.to_owned(),
                RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap())
                    .unwrap(),
            );
        }
        let transport = RsaPublicKey::from_public_key_pem(&transport_pem).unwrap();
        Self {
            _dir: dir,
            child,
            url,
            client,
            keys,
            transport,
            db_path: database,
            workspace: workspace_root,
            model: MockModel::start().await,
            held: Vec::new(),
        }
    }

    fn token(&self, product: &str) -> String {
        let key = self
            .keys
            .get(product)
            .unwrap_or_else(|| panic!("key for {product}"))
            .clone();
        let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            json!({
                "iss":product,"aud":"anywhere-engine","iat":now,"exp":now+300,
                "product_auth_version":"1","product_key_version":"1",
            })
            .to_string(),
        );
        let signed = format!("{header}.{claims}");
        let signature = SigningKey::<Sha256>::new(key).sign(signed.as_bytes());
        format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
    }

    /// CF-17 `$enc` envelope for device tokens carried in request bodies.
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

    async fn post_raw(&self, token: Option<&str>, path: &str, body: Value) -> (StatusCode, Value) {
        let mut request = self.client.post(format!("{}{path}", self.url));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.json(&body).send().await.unwrap();
        let status = response.status();
        (status, response.json().await.unwrap())
    }

    async fn post_as(&self, product: &str, path: &str, body: Value) -> (StatusCode, Value) {
        self.post_raw(Some(&self.token(product)), path, body).await
    }

    async fn post_ok(&self, path: &str, body: Value) -> Value {
        let (status, value) = self.post_as(OWNER, path, body).await;
        assert!(status.is_success(), "{path}: {status} {value}");
        value
    }

    /// One catalog probe: the response must carry exactly this code, and the
    /// status where the implementation matches the catalog's column.
    async fn probe(
        &self,
        seen: &mut HashSet<&'static str>,
        product: &str,
        path: &str,
        body: Value,
        code: &'static str,
        status: Option<StatusCode>,
    ) -> Value {
        let (actual_status, body) = self.post_as(product, path, body).await;
        assert_eq!(body["error"].as_str().or_else(|| body["error"]["code"].as_str()), Some(code), "{path}: expected {code}, got {actual_status} {body}");
        if let Some(expected) = status {
            assert_eq!(actual_status, expected, "{path}: {code} status");
        }
        seen.insert(code);
        body
    }

    /// One catalog probe with a raw (non-JSON) body, for multipart uploads.
    async fn probe_raw(
        &self,
        seen: &mut HashSet<&'static str>,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
        code: &'static str,
        status: Option<StatusCode>,
    ) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(self.token(OWNER))
            .header("content-type", content_type)
            .body(body)
            .send()
            .await
            .unwrap();
        let actual_status = response.status();
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["error"].as_str().or_else(|| body["error"]["code"].as_str()), Some(code), "{path}: expected {code}, got {actual_status} {body}");
        if let Some(expected) = status {
            assert_eq!(actual_status, expected, "{path}: {code} status");
        }
        seen.insert(code);
    }

    fn database(&self) -> Connection {
        let db = Connection::open_with_flags(&self.db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
    }

    /// A read-write connection for arranging fixture preconditions the HTTP
    /// surface cannot build (corrupted rows, registration rows).
    fn writable_database(&self) -> Connection {
        let db = Connection::open(&self.db_path).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
    }

    fn count(&self, sql: &str, params: impl rusqlite::Params) -> i64 {
        self.database()
            .query_row(sql, params, |row| row.get(0))
            .unwrap()
    }

    async fn eventually<T>(
        &self,
        description: &str,
        mut read: impl FnMut(&Connection) -> Option<T>,
    ) -> T {
        timeout(BUDGET, async {
            loop {
                let db = self.database();
                if let Some(value) = read(&db) {
                    return value;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("engine never persisted {description}"))
    }

    async fn wait_status(&self, session: &str, agent: &str, status: &str) {
        self.eventually(&format!("{agent} status {status}"), |db| {
            let current: String = db
                .query_row(
                    "SELECT status FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
                    [session, agent],
                    |row| row.get(0),
                )
                .ok()?;
            (current == status).then_some(())
        })
        .await;
    }

    async fn deliver(&self, session: &str, request_id: &str, config: Value) -> Value {
        let receipt = self
            .post_ok(
                "/sessions/inputs/submit",
                json!({
                    "session_id":session,"request_id":request_id,
                    "input":{"kind":"message","text":format!("surface task {request_id}")},"config":config,
                }),
            )
            .await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":request_id}));
        receipt
    }

    async fn shutdown(mut self) {
        self.child
            .stdin
            .take()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(BUDGET, self.child.wait()).await.unwrap().unwrap().success(),
            "graceful engine shutdown"
        );
    }
}

struct MockModel {
    url: String,
    turns: mpsc::Receiver<Turn>,
    parked: Vec<Turn>,
    _server: JoinSet<()>,
}

struct Turn {
    request: Value,
    reply: mpsc::Sender<String>,
}

impl MockModel {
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
                                TokioIo::new(socket),
                                service_fn(move |request| capture(request, sender.clone())),
                            ).await;
                            // Stopping a Run closes its model connection while the
                            // fixture deliberately withholds the response.
                            if let Err(error) = result {
                                assert!(error.is_incomplete_message(), "mock HTTP: {error}");
                            }
                        });
                    }
                    complete = requests.join_next(), if !requests.is_empty() => {
                        complete.unwrap().unwrap();
                    }
                }
            }
        });
        Self { url, turns, parked: Vec::new(), _server: server }
    }

    async fn next(&mut self) -> Turn {
        timeout(BUDGET, self.turns.recv())
            .await
            .expect("model request arrives")
            .expect("mock still live")
    }

    /// The next turn of the given model; turns of the other model park.
    async fn next_of(&mut self, name: &str) -> Turn {
        let wanted = json!(name);
        if let Some(index) = self.parked.iter().position(|turn| turn.request["model"] == wanted) {
            return self.parked.remove(index);
        }
        loop {
            let turn = self.next().await;
            if turn.request["model"] == wanted {
                return turn;
            }
            self.parked.push(turn);
        }
    }
}

async fn capture(
    request: Request<Incoming>,
    sender: mpsc::Sender<Turn>,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, std::convert::Infallible> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let (reply, events) = mpsc::channel(4);
    sender
        .send(Turn { request: serde_json::from_slice(&body).unwrap(), reply })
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

fn event(kind: &str, payload: Value) -> String {
    let mut payload = payload;
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}

impl Turn {
    fn finish(self, text: &str) {
        self.reply
            .try_send(event("response.output_text.delta", json!({"delta":text})))
            .unwrap();
        self.reply
            .try_send(event("response.completed", json!({"response":{"status":"completed"}})))
            .unwrap();
    }
}

/// A scriptable HTTP device speaking the protocol envelope: it answers identity,
/// capabilities, and then either refuses exec (unsupported) or
/// signs every command receipt with a corrupted fingerprint (result unknown).
struct FakeDevice {
    mode: std::sync::Arc<std::sync::Mutex<Mode>>,
    _server: JoinSet<()>,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// The Device refuses commands before their side effects.
    Observe,
    /// The same environment facts, but every command receipt is
    /// uncorrelated with its request.
    CorruptReceipt,
}

const FAKE_DEVICE: &str = "surface-fake-device";
const FAKE_RUNTIME: &str = "surface-fake-runtime";

impl FakeDevice {
    async fn start() -> (Self, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mode = std::sync::Arc::new(std::sync::Mutex::new(Mode::Observe));
        let mut server = JoinSet::new();
        let mode_for_server = mode.clone();
        server.spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((socket, _)) => {
                        let mode = mode_for_server.clone();
                        tokio::spawn(serve_device(socket, mode));
                    }
                    Err(_) => return,
                }
            }
        });
        (Self { mode, _server: server }, url)
    }

    fn set(&self, mode: Mode) {
        *self.mode.lock().unwrap() = mode;
    }
}

async fn serve_device(socket: TcpStream, mode: std::sync::Arc<std::sync::Mutex<Mode>>) {
    let mut reader = BufReader::new(socket);
    loop {
        let Some((path, command)) = read_device_request(&mut reader).await else { return; };
        if path == "/v1/device/identity" {
            let identity = json!({
                "protocol_version":protocol_version(),"device_id":FAKE_DEVICE,
                "runtime_instance_id":FAKE_RUNTIME,
            });
            if write_device_response(reader.get_mut(), &identity).await.is_err() {
                return;
            }
            continue;
        }
        assert_eq!(path, "/v1/device");
        let current = *mode.lock().unwrap();
        let result = match command["operation"].as_str().unwrap() {
            "capabilities" => {
                let mut facts = json!({
                    "protocol_version":protocol_version(),"device_id":FAKE_DEVICE,
                    "runtime_instance_id":FAKE_RUNTIME,
                    "os":"posix","request_dedupe":false,"directories":{},
                    "directory_status":{"home":"missing","tmp":"missing","desktop":"missing",
                        "downloads":"missing","documents":"missing","pictures":"missing",
                        "music":"missing","movies":"missing"},
                    "scan_no_follow_symlinks":true,
                });
                facts["admission_clock"] = admission_clock(&command);
                facts
            }
            _ => json!({}),
        };
        let reply = {
            // Every command receipt carries the fingerprint of the request it
            // answers, computed over the same projection the engine signs
            // (nine request fields plus the authorization identity). The
            // corrupt-receipt mode deliberately breaks the request id match.
            let mut request = command.clone();
            // Capabilities receipts stay verifiable so the bind succeeds; only
            // the actual command receipt is uncorrelated.
            if current == Mode::CorruptReceipt && command["operation"] != "capabilities" {
                request["request_id"] = json!("corrupted-on-purpose");
            }
            let fingerprint = request_fingerprint(&request);
            let mut reply = json!({
                "device_id":FAKE_DEVICE,"runtime_instance_id":FAKE_RUNTIME,
                "request_id":command["request_id"],
                "operation":command["operation"],
                "request_fingerprint":fingerprint,
                "state":"completed","result_certainty":"known","result":result,
            });
            if current == Mode::Observe && command["operation"] == "exec" {
                reply.as_object_mut().unwrap().remove("result");
                reply["state"] = json!("rejected");
                reply["result_certainty"] = json!("not_executed");
                reply["error"] = json!({"code":"DEVICE_UNSUPPORTED","detail":"Fixture command unavailable"});
            }
            reply
        };
        if write_device_response(reader.get_mut(), &reply).await.is_err() {
            return;
        }
    }
}

/// The protocol version the shipped contract states: what a well-formed peer announces.
fn protocol_version() -> Value {
    serde_json::from_str::<Value>(include_str!(
        "../../../../device-protocol/contracts/manifest.json"
    ))
    .unwrap()["protocol_version"]
    .clone()
}

fn admission_clock(command: &Value) -> Value {
    json!({
        "domain":"device_runtime_monotonic","clock_id":"surface-clock",
        "sample_id":"surface-sample","runtime_instance_id":FAKE_RUNTIME,
        "probe_request_id":command["request_id"],
        "device_sent_at":"2030-01-01T00:00:00Z",
        "sample_expires_at":"2030-01-01T00:05:00Z","precision_ms":1,
        "max_rate_error_ppm":1000,"default_admission_horizon_ms":30000,
        "max_admission_horizon_ms":300000,
    })
}

/// The engine signs command receipts over this exact projection
/// (`device_tools::http::fingerprint`): nine request fields plus the
/// authorization identity, digested with the incremental JCS variant below.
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

async fn read_device_request(reader: &mut BufReader<TcpStream>) -> Option<(String, Value)> {
    let mut line = String::new();
    reader.read_line(&mut line).await.ok()?;
    if line.is_empty() {
        return None;
    }
    let path = line.split_ascii_whitespace().nth(1)?.to_owned();
    let mut length = 0usize;
    loop {
        line.clear();
        reader.read_line(&mut line).await.ok()?;
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().ok()?;
        }
    }
    let mut body = vec![0u8; length];
    if length > 0 {
        // Read through the BufReader: the body may already sit in its buffer.
        reader.read_exact(&mut body).await.ok()?;
    }
    let command = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).ok()?
    };
    Some((path, command))
}

async fn write_device_response(socket: &mut TcpStream, body: &Value) -> std::io::Result<()> {
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    socket.write_all(response.as_bytes()).await?;
    socket.flush().await?;
    socket.shutdown().await
}

fn local_workspace(root: &std::path::Path) -> Value {
    json!({
        "id":"surface-workspace","path":root,
        "device":{"id":"surface-local","type":"local","root":root},
    })
}

fn http_device(base_url: &str, sealed: Value) -> Value {
    json!({
        "id":"surface-remote","type":"http","root":"/surface",
        "base_url":base_url,"token":sealed,
    })
}

async fn read_http_response(socket: &mut TcpStream) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let allowance = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!allowance.is_zero(), "upload response timed out: {}", String::from_utf8_lossy(&raw));
        let read = timeout(allowance, socket.read(&mut buf))
            .await
            .expect("upload response wait")
            .expect("upload response read");
        assert!(read > 0, "upload response closed early: {}", String::from_utf8_lossy(&raw));
        raw.extend_from_slice(&buf[..read]);
        let Some(header_end) = raw.windows(4).position(|mark| mark == b"\r\n\r\n") else {
            continue;
        };
        let head = std::str::from_utf8(&raw[..header_end]).expect("response header text");
        let length = head
            .split("\r\n")
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length").then(|| value.trim())
            })
            .and_then(|value| value.parse::<usize>().ok())
            .expect("response content-length");
        let body_at = header_end + 4;
        while raw.len() < body_at + length {
            let allowance = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(!allowance.is_zero(), "upload body timed out");
            let read = timeout(allowance, socket.read(&mut buf))
                .await
                .expect("upload body wait")
                .expect("upload body read");
            assert!(read > 0, "upload body closed early");
            raw.extend_from_slice(&buf[..read]);
        }
        raw.truncate(body_at + length);
        return raw;
    }
}

/// Send `body`, pause before the last 64 KiB, then finish and read one response.
/// The pause is the stimulus: it leaves the client mid-body, which is when a
/// server that stops reading at the upload ceiling resets the socket.
async fn upload_withholding_the_tail(
    url: &str,
    token: &str,
    content_type: &str,
    body: &[u8],
) -> (StatusCode, Value) {
    const TAIL: usize = 64 * 1024;
    assert!(body.len() > TAIL, "upload must withhold a tail");
    let address = url.trim_start_matches("http://");
    let mut socket = TcpStream::connect(address).await.expect("upload socket");
    let head = format!(
        "POST /v1/devices/files/write HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
    );
    let split = body.len() - TAIL;
    socket.write_all(head.as_bytes()).await.expect("upload headers");
    socket.write_all(&body[..split]).await.expect("upload prefix");
    sleep(Duration::from_millis(200)).await;
    socket.write_all(&body[split..]).await.expect(
        "oversized upload must stay writable until PAYLOAD_TOO_LARGE can be read",
    );
    let raw = read_http_response(&mut socket).await;
    let split_at = raw.windows(4).position(|mark| mark == b"\r\n\r\n").expect("response headers");
    let head = std::str::from_utf8(&raw[..split_at]).expect("response header text");
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .and_then(|code| StatusCode::from_u16(code).ok())
        .expect("response status");
    let value = serde_json::from_slice(&raw[split_at + 4..]).expect("response json");
    (status, value)
}

/// Send `body` minus its last KiB and return the socket still mid-request.
/// The Engine has admitted the upload and is waiting for the rest, which is
/// what keeps an ingress slot reserved for the RESOURCE_EXHAUSTED probe.
async fn upload_withholding(url: &str, token: &str, content_type: &str, body: &[u8]) -> TcpStream {
    const TAIL: usize = 1024;
    assert!(body.len() > TAIL, "upload must withhold a tail");
    let address = url.trim_start_matches("http://");
    let mut socket = TcpStream::connect(address).await.expect("held upload socket");
    let head = format!(
        "POST /v1/devices/files/write HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
    );
    socket.write_all(head.as_bytes()).await.expect("held upload headers");
    socket.write_all(&body[..body.len() - TAIL]).await.expect("held upload prefix");
    socket
}

fn multipart(boundary: &str, meta: &Value, content: &[u8]) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    payload.extend_from_slice(b"Content-Disposition: form-data; name=\"meta\"\r\n\r\n");
    payload.extend_from_slice(meta.to_string().as_bytes());
    payload.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
    payload.extend_from_slice(b"Content-Disposition: form-data; name=\"content\"\r\n\r\n");
    payload.extend_from_slice(content);
    payload.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    payload
}

// @scenario rewind-admission-race@075c452eed3d5dee
#[tokio::test]
// @scenario device-capability-gates@3107b2583c1c1814
// @scenario device-entry-exec@7ff12d29bae8b99a
async fn error_catalog_is_closed_in_both_directions() {
    let mut seen: HashSet<&'static str> = HashSet::new();
    let mut engine = Engine::start(false).await;
    let model_url = engine.model.url.clone();
    let plain = || config(&model_url, "surface-main");

    // ---- Authentication: no credentials at all.
    let (status, body) = engine
        .post_raw(None, "/sessions/create", json!({"request_id":"probe-anonymous"}))
        .await;
    assert_eq!((status, body["error"]["code"].as_str().unwrap()),
        (StatusCode::UNAUTHORIZED, "UNAUTHORIZED"));
    seen.insert("UNAUTHORIZED");

    // ---- Routing: unknown and retired lifecycle paths return 404.
    for path in ["/v1/definitely-not-a-route", "/v1/sessions/archive", "/v1/sessions/delete-archived"] {
        let (status, body) = engine.post_as(OWNER, path, json!({})).await;
        assert_eq!((status, body["error"].as_str()), (StatusCode::NOT_FOUND, Some("NOT_FOUND")), "{path}");
    }
    seen.insert("NOT_FOUND");

    // ---- The working session every later probe leans on.
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"probe-main"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();

    // ---- The creation background: anything but a list of messages (SK-01).
    engine
        .probe(&mut seen, OWNER, "/sessions/create",
            json!({"request_id":"probe-bad-background","background_messages":{"role":"user"}}),
            "INVALID_BACKGROUND", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- Argument and config requirements. SK-10's pagination ceiling reuses
    // the catalog's INVALID_ARGUMENT.
    engine
        .probe(&mut seen, OWNER, "/sessions/timeline/read",
            json!({"session_id":&session,"agent_id":MAIN,"limit":101}),
            "INVALID_ARGUMENT", Some(StatusCode::BAD_REQUEST))
        .await;
    let receipt = engine.post_ok("/sessions/inputs/submit", json!({
        "session_id":&session,"request_id":"no-config",
        "input":{"kind":"message","text":"no model configured"},
    })).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"no-config"}));
    let rejected = engine.eventually("configuration rejection", |db| {
        db.query_row(
            "SELECT json_extract(content, '$.error.code') FROM journal
             WHERE session_id = ?1 AND type = 'input.rejected'
               AND json_extract(content, '$.request_id') = 'no-config'",
            [&session], |row| row.get::<_, String>(0),
        ).ok()
    }).await;
    assert_eq!(rejected, "INVALID_CONFIG");

    let mut bad_config = plain();
    bad_config["models"][0]["base_url"] = json!(false);
    engine
        .probe(&mut seen, OWNER, "/sessions/inputs/submit", json!({
            "session_id":&session,"request_id":"bad-config",
            "input":{"kind":"message","text":"invalid model base URL"},"config":bad_config,
        }), "INVALID_CONFIG", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- Agent existence is observable on the agent-addressed timeline.
    engine
        .probe(&mut seen, OWNER, "/sessions/timeline/read", json!({
            "session_id":&session,"agent_id":"nobody",
        }), "AGENT_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- History: a run id this agent never had.
    engine
        .probe(&mut seen, OWNER, "/sessions/timeline/read",
            json!({"session_id":&session,"agent_id":MAIN,"run_id":"run-does-not-exist"}),
            "RUN_NOT_FOUND", None)
        .await;

    // ---- Same request id, different content: the retry conflict.
    engine
        .probe(&mut seen, OWNER, "/sessions/create",
            json!({"request_id":"probe-main","main_agent_id":"different"}),
            "REQUEST_CONFLICT", Some(StatusCode::CONFLICT))
        .await;

    // ---- Identity: another product must not reach an authenticated session.
    let (status, foreign) = engine.post_as(OTHER, "/sessions/inputs/submit", json!({
        "session_id":&session,"request_id":"foreign-send",
        "input":{"kind":"message","text":"foreign product"},"config":plain(),
    })).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(foreign["error"]["code"], "SESSION_NOT_FOUND");
    engine.probe(&mut seen, OTHER, "/v1/sessions/subagents/stop", json!({
        "session_id":&session,"agent_id":MAIN,
    }), "FORBIDDEN", Some(StatusCode::FORBIDDEN)).await;

    // ---- Fork boundaries: an unknown source session and an invalid checkpoint.
    engine
        .probe(&mut seen, OWNER, "/sessions/fork", json!({
            "session_id":"s-unknown-source","checkpoint_id":"cp-1","request_id":"fork-unknown",
        }),
        "SESSION_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;
    engine
        .probe(&mut seen, OWNER, "/sessions/fork", json!({
            "session_id":&session,"checkpoint_id":"cp-0","request_id":"fork-zero",
        }),
        "INVALID_ARGUMENT", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- The single-target subagent entry rejects the main agent.
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/subagents/stop",
            json!({"session_id":&session,"agent_id":MAIN}),
            "NOT_A_SUBAGENT", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- SK-08: an open block that never existed cannot be answered.
    engine
        .probe(&mut seen, OWNER, "/sessions/blocks/respond",
            json!({"session_id":&session,"block_id":"no-such-block",
                "response":{"kind":"approval","decision":"approved"}}),
            "BLOCK_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- INPUT_NOT_FOUND: withdraw an input a finished run has read in.
    let submitted = engine.post_ok("/sessions/inputs/submit", json!({
        "session_id": &session,
        "request_id": "consume-me",
        "input": {"kind":"message", "text":"Read this input"},
        "config": {
            "agent": {"name":"assistant", "model_policy":{"model_id":"fixture"}, "tools":[]},
            "models": [{
                "id":"fixture", "provider":"openai-responses", "name":"surface-main",
                "base_url":&model_url, "context_window_tokens":32768, "max_tokens":1024,
                "input_types":["text/plain"], "default_thinking_level":"medium",
                "thinking_levels":[{"id":"medium"}]
            }],
            "permission": {"preset":"readonly"}
        },
    })).await;
    assert_eq!(submitted, json!({"request_id":"consume-me", "status":"accepted"}));
    let turn = engine.model.next_of("surface-main").await;
    turn.finish("consumed and answered");
    engine
        .eventually("consumed run completed", |db| {
            let raw: Option<String> = db
                .query_row(
                    "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
                     AND type = 'run.ended' ORDER BY seq DESC LIMIT 1",
                    [&session, MAIN],
                    |row| row.get(0),
                )
                .ok();
            raw.map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
                .filter(|ended| ended["outcome"] == "completed")
                .map(|_| ())
        })
        .await;
    let (status, body) = engine.post_as(OWNER, "/sessions/inputs/withdraw", json!({
        "session_id": &session, "input_request_id": "consume-me",
    })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "INPUT_NOT_FOUND");
    seen.insert("INPUT_NOT_FOUND");

    let history = engine.post_ok("/sessions/timeline/read", json!({"session_id":&session})).await;
    let rewind_checkpoint = history["items"].as_array().unwrap().iter()
        .find_map(|item| item["rewind_checkpoint_id"].as_str())
        .expect("completed Run publishes a rewind checkpoint");
    // ---- AGENT_BUSY: a rewind while a run is in flight.
    engine
        .deliver(&session, "hold-run", plain())
        .await;
    let hang = engine.model.next_of("surface-main").await;
    engine.held.push(hang);
    engine.wait_status(&session, MAIN, "running").await;
    engine
        .probe(&mut seen, OWNER, "/sessions/rewind",
            json!({"session_id":&session,"request_id":"busy-rewind","checkpoint_id":rewind_checkpoint}),
            "AGENT_BUSY", Some(StatusCode::BAD_REQUEST))
        .await;
    let opening = engine
        .post_ok("/sessions/timeline/read", json!({"session_id": &session}))
        .await;
    let run_id = opening["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    let stopped = engine
        .post_ok("/sessions/stop", json!({"session_id": &session, "run_id": run_id}))
        .await;
    assert_eq!(stopped, json!({"status": "accepted", "run_id": run_id}));
    engine.wait_status(&session, MAIN, "idle").await;

    // An idle session still needs a valid checkpoint.
    engine
        .probe(&mut seen, OWNER, "/sessions/rewind",
            json!({"session_id":&session,"request_id":"boundary-rewind","checkpoint_id":"not-a-checkpoint"}),
            "INVALID_ARGUMENT", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- ARCHIVE_BLOCKED: an in-flight run blocks the archive.
    engine
        .deliver(&session, "open-delivery", plain())
        .await;
    let hang = engine.model.next_of("surface-main").await;
    engine.held.push(hang);
    engine.wait_status(&session, MAIN, "running").await;
    let blocked = engine
        .probe(&mut seen, OWNER, "/sessions/archive",
            json!({"session_id":&session,"request_id":"archive-running"}),
            "ARCHIVE_BLOCKED", Some(StatusCode::BAD_REQUEST))
        .await;
    assert_eq!(blocked["error"]["details"], json!({
        "activity": "running", "pending_block_count": 0, "queued_input_count": 0,
    }));
    let opening = engine
        .post_ok("/sessions/timeline/read", json!({"session_id": &session}))
        .await;
    let run_id = opening["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    let stopped = engine
        .post_ok("/sessions/stop", json!({"session_id": &session, "run_id": run_id}))
        .await;
    assert_eq!(stopped, json!({"status": "accepted", "run_id": run_id}));
    engine.wait_status(&session, MAIN, "idle").await;

    // ---- ARCHIVE_DELETE_DISABLED: the deployment policy keeps deletion off.
    engine
        .probe(&mut seen, OWNER, "/sessions/delete",
            json!({"session_id":&session,"request_id":"delete-disabled"}),
            "ARCHIVE_DELETE_DISABLED", Some(StatusCode::FORBIDDEN))
        .await;

    // ---- DEVICE_UNAVAILABLE: images with no device to materialize on.
    let (status, unavailable) = engine.post_as(OWNER, "/sessions/inputs/submit", json!({
        "session_id":&session,"request_id":"imageless-device","config":plain(),
        "input":{"kind":"message","text":"look at this picture","images":[{
            "media_type":"image/png",
            "data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC",
        }]},
    })).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{unavailable}");
    assert_eq!(unavailable["error"]["code"], "DEVICE_UNAVAILABLE");
    seen.insert("DEVICE_UNAVAILABLE");

    // ---- CONTEXT_TOO_LARGE: a consumed oversized message exceeds the read
    // budget of the context view. The 17 MiB body itself is accepted (SK-10);
    // a window large enough to keep the predictive compaction trigger quiet
    // lets the run consume it normally, and only the read surface objects.
    let big = "x".repeat(17 * 1024 * 1024);
    let mut wide_config = plain();
    wide_config["models"][0]["context_window_tokens"] = json!(100_000_000);
    let receipt = engine
        .post_ok("/sessions/inputs/submit", json!({
            "session_id":&session,"request_id":"big-message",
            "input":{"kind":"message","text":big},"config":wide_config,
        }))
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"big-message"}),
        "SK-10: no transport byte limit on product JSON");
    let turn = engine.model.next_of("surface-main").await;
    turn.finish("big message consumed");
    engine.wait_status(&session, MAIN, "idle").await;
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/context",
            json!({"session_id":&session,"agent_id":MAIN}),
            "CONTEXT_TOO_LARGE", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- Storage integrity: a corrupted digest and an unsupported format on
    // the newest journal row surface through the debug journal read.
    let latest: i64 = engine.count(
        "SELECT MAX(seq) FROM journal WHERE session_id = ?1 AND agent_id = ?2",
        [&session, MAIN],
    );
    {
        let db = engine.writable_database();
        let original_version: i64 = db
            .query_row("SELECT format_version FROM journal WHERE seq = ?1", [latest], |row| row.get(0))
            .unwrap();
        let original_digest: String = db
            .query_row("SELECT content_digest FROM journal WHERE seq = ?1", [latest], |row| row.get(0))
            .unwrap();
        db.execute("UPDATE journal SET format_version = 999 WHERE seq = ?1", [latest]).unwrap();
        drop(db);
        engine
            .probe(&mut seen, OWNER, "/v1/journal",
                json!({"session_id":&session,"agent_id":MAIN,"limit":10}),
                "JOURNAL_FORMAT_UNSUPPORTED", Some(StatusCode::INTERNAL_SERVER_ERROR))
            .await;
        let db = engine.writable_database();
        db.execute(
            "UPDATE journal SET format_version = ?2 WHERE seq = ?1",
            rusqlite::params![latest, original_version],
        )
        .unwrap();
        db.execute(
            "UPDATE journal SET content_digest = 'corrupted-digest' WHERE seq = ?1",
            [latest],
        )
        .unwrap();
        drop(db);
        engine
            .probe(&mut seen, OWNER, "/v1/journal",
                json!({"session_id":&session,"agent_id":MAIN,"limit":10}),
                "STORAGE_CORRUPTED", Some(StatusCode::INTERNAL_SERVER_ERROR))
            .await;
        let db = engine.writable_database();
        db.execute(
            "UPDATE journal SET content_digest = ?2 WHERE seq = ?1",
            rusqlite::params![latest, original_digest],
        )
        .unwrap();
    }

    // ---- Background process entries. A registration row without its original
    // stable device identity cannot be stopped (PROCESS_NOT_FOUND) and has no
    // log to fall back to (PROCESS_LOG_UNAVAILABLE).
    engine.writable_database().execute(
        "INSERT INTO background_process (session_id, agent_id, process_id, call_id,
             device_id, stable_device_id, runtime_instance_id, workspace_id, note, registered_at, product_id)
         VALUES (?1, ?2, 'logless-process', 'call-log', 'host-ref', NULL, NULL, NULL,
             'surface fixture', ?3, ?4)",
        rusqlite::params![
            session,
            MAIN,
            SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs_f64(),
            OWNER,
        ],
    )
    .unwrap();
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/processes/stop",
            json!({"session_id":&session,"agent_id":MAIN,"process_id":"logless-process"}),
            "PROCESS_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/processes/log",
            json!({"session_id":&session,"agent_id":MAIN,"process_id":"logless-process"}),
            "PROCESS_LOG_UNAVAILABLE", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- Device operation entries. The local device serves the file probes.
    let root = engine.workspace.clone();
    fs::write(root.join("hello.txt"), "surface fixture").unwrap();
    fs::create_dir(root.join("subdir")).unwrap();
    engine
        .probe(&mut seen, OWNER, "/v1/devices/probe",
            json!({"authorization_context_id":"surface-context",
                "workspace":{"id":"w","path":root,"device":{
                "id":"banana","type":"banana","root":root}}}),
            "DEVICE_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"surface-context","workspace":local_workspace(&root),"path":"missing.txt"}),
            "PATH_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"surface-context","workspace":local_workspace(&root),"path":"subdir"}),
            "NOT_A_FILE", Some(StatusCode::BAD_REQUEST))
        .await;
    // Batch entries answer per item (DO-06): the list of a file path carries
    // NOT_A_DIRECTORY inside a 200 result row.
    let listed = engine
        .post_ok("/v1/devices/files/list",
            json!({"authorization_context_id":"surface-context","workspace":local_workspace(&root),"paths":["hello.txt"]}))
        .await;
    assert_eq!(
        listed["results"][0]["error"], "NOT_A_DIRECTORY",
        "listing a file path reports the per-item error: {listed}"
    );
    seen.insert("NOT_A_DIRECTORY");
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/mkdir",
            json!({"authorization_context_id":"surface-context","workspace":local_workspace(&root),"path":"hello.txt"}),
            "PATH_EXISTS", Some(StatusCode::BAD_REQUEST))
        .await;
    let boundary = "surface-boundary-9271";
    engine
        .probe_raw(&mut seen, "/v1/devices/files/write",
            &format!("multipart/form-data; boundary={boundary}"),
            multipart(boundary,
                &json!({"authorization_context_id":"surface-context",
                    "workspace":local_workspace(&root),"path":"hello.txt",
                    "request_id":"surface-write-conflict","create_new":true}),
                b"overwritten"),
            "FILE_CONFLICT", Some(StatusCode::BAD_REQUEST))
        .await;

    // ---- PAYLOAD_TOO_LARGE: the device upload byte ceiling (DO-07) is the
    // one transport limit SK-10 keeps. The tail is withheld briefly so the
    // client is still writing when a server that stops at the ceiling would
    // already have closed; the closed error code must still come back.
    let oversized = vec![0u8; 52 * 1024 * 1024];
    let upload = multipart(boundary,
        &json!({"authorization_context_id":"surface-context",
            "workspace":local_workspace(&root),"path":"huge.bin",
            "request_id":"surface-write-huge"}),
        &oversized);
    let content_type = format!("multipart/form-data; boundary={boundary}");
    let (actual_status, body) = upload_withholding_the_tail(
        &engine.url, &engine.token(OWNER), &content_type, &upload,
    ).await;
    assert_eq!(
        body["error"].as_str().or_else(|| body["error"]["code"].as_str()),
        Some("PAYLOAD_TOO_LARGE"),
        "/v1/devices/files/write: expected PAYLOAD_TOO_LARGE, got {actual_status} {body}"
    );
    assert_eq!(actual_status, StatusCode::PAYLOAD_TOO_LARGE, "/v1/devices/files/write: PAYLOAD_TOO_LARGE status");
    seen.insert("PAYLOAD_TOO_LARGE");
    drop(oversized);

    // ---- RESOURCE_EXHAUSTED: the four upload slots the Engine reserves for
    // multipart ingress (DO-07). Each held upload is admitted and then parked
    // mid-body, so it keeps its slot; the fifth write finds none and is refused
    // before anything reaches the Device. A read is served meanwhile, so the
    // refusal is capacity for this one operation, not an outage.
    let held_boundary = "surface-held-4242";
    let held_type = format!("multipart/form-data; boundary={held_boundary}");
    let held_body = multipart(held_boundary,
        &json!({"authorization_context_id":"surface-context",
            "workspace":local_workspace(&root),"path":"held.bin","request_id":"surface-held"}),
        &vec![7u8; 256 * 1024]);
    let token = engine.token(OWNER);
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(upload_withholding(&engine.url, &token, &held_type, &held_body).await);
        sleep(Duration::from_millis(150)).await;
    }
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"surface-context","workspace":local_workspace(&root),"path":"missing.txt"}),
            "PATH_NOT_FOUND", Some(StatusCode::BAD_REQUEST))
        .await;
    let response = engine
        .client
        .post(format!("{}/v1/devices/files/write", engine.url))
        .bearer_auth(&token)
        .header("content-type", &held_type)
        .body(multipart(held_boundary,
            &json!({"authorization_context_id":"surface-context",
                "workspace":local_workspace(&root),"path":"held.bin","request_id":"surface-fifth"}),
            b"tiny"))
        .send()
        .await
        .unwrap();
    let status_exhausted = response.status();
    let exhausted: Value = response.json().await.unwrap();
    assert_eq!(exhausted["error"], "RESOURCE_EXHAUSTED", "{status_exhausted} {exhausted}");
    assert_eq!(status_exhausted, StatusCode::SERVICE_UNAVAILABLE, "RESOURCE_EXHAUSTED status");
    // A write is a side effect, so the refusal states it never left the Engine.
    assert_eq!(exhausted["dispatch_stage"], "not_sent", "{exhausted}");
    assert_eq!(exhausted["result_certainty"], "not_executed", "{exhausted}");
    seen.insert("RESOURCE_EXHAUSTED");
    for mut socket in held {
        let _ = socket.write_all(&held_body[held_body.len() - 1024..]).await;
        let _ = read_http_response(&mut socket).await;
    }

    // ---- ENGINE_UNAVAILABLE: a real Store fault under the device entry. With
    // the `products` table renamed, `product_auth_snapshot` fails, and the
    // Engine must name itself (A13/A14): no Device was contacted, so the
    // SDK's `check_device` recovery for `DEVICE_UNAVAILABLE` would be wrong.
    // Pinned on the status too, since the catalog lists it as 503.
    engine
        .writable_database()
        .execute("ALTER TABLE products RENAME TO products_broken", [])
        .unwrap();
    let (status, unavailable) = engine
        .post_as(OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"surface-context","workspace":local_workspace(&root),"path":"hello.txt"}))
        .await;
    engine
        .writable_database()
        .execute("ALTER TABLE products_broken RENAME TO products", [])
        .unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{unavailable}");
    assert_eq!(unavailable["error"], "ENGINE_UNAVAILABLE", "{unavailable}");
    assert_ne!(unavailable["error"], "DEVICE_UNAVAILABLE", "a Store fault involves no Device");
    // The detail names the Engine's own authorization storage, which is the
    // `authority_unavailable` path (`admit_product` or `CurrentProduct::check`),
    // not the drain refusal ("Engine is draining") nor a Device detail.
    let detail = unavailable["detail"].as_str().unwrap();
    assert!(detail.contains("authorization storage"), "{unavailable}");
    seen.insert("ENGINE_UNAVAILABLE");

    // ---- An HTTP device that refuses the connection is unreachable.
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = dead.local_addr().unwrap().port();
    drop(dead);
    let sealed = engine.seal_token("surface-device-token");
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"surface-context",
                "workspace":{"id":"w","path":"/surface",
                "device":http_device(&format!("http://127.0.0.1:{dead_port}"), sealed.clone())},
                "path":"whatever.txt"}),
            "DEVICE_UNREACHABLE", None)
        .await;

    // ---- The scriptable device: capabilities without the run kind reject
    // exec; a corrupted receipt turns the write into RESULT_UNKNOWN.
    let (fake, fake_url) = FakeDevice::start().await;
    engine
        .probe(&mut seen, OWNER, "/v1/devices/exec",
            json!({"authorization_context_id":"surface-context",
                "workspace":{"id":"w","path":"/surface",
                "device":http_device(&fake_url, sealed.clone())},
                "request_id":"surface-exec","command":"echo surface"}),
            "DEVICE_UNSUPPORTED", Some(StatusCode::BAD_REQUEST))
        .await;
    fake.set(Mode::CorruptReceipt);
    engine
        .probe_raw(&mut seen, "/v1/devices/files/write",
            &format!("multipart/form-data; boundary={boundary}"),
            multipart(boundary,
                &json!({"authorization_context_id":"surface-context",
                    "workspace":{"id":"w","path":"/surface",
                    "device":http_device(&fake_url, sealed.clone())},
                    "path":"unwritten.txt","request_id":"surface-write-unknown"}),
                b"surface bytes"),
            "RESULT_UNKNOWN", Some(StatusCode::SERVICE_UNAVAILABLE))
        .await;
    drop(fake);

    // ---- Close the first deployment; the drain window itself is not
    // deterministic enough to pin ENGINE_UNAVAILABLE (see the module comment).
    engine.shutdown().await;

    // ---- The archive-delete-enabled deployment: a hot session is not archived.
    let engine = Engine::start(true).await;
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"delete-hot"}))
        .await;
    let hot = created["session_id"].as_str().unwrap().to_owned();
    engine
        .probe(&mut seen, OWNER, "/sessions/delete",
            json!({"session_id":&hot,"request_id":"delete-hot-session"}),
            "SESSION_NOT_ARCHIVED", Some(StatusCode::BAD_REQUEST))
        .await;
    // ---- SESSION_ARCHIVED: once archived, a hot-session operation such as
    // sending a message is refused before any fact is written (SK-07, AR-01).
    let archived = engine
        .post_ok("/sessions/archive", json!({"session_id":&hot,"request_id":"archive-hot"}))
        .await;
    assert_eq!(archived["status"], "archived");
    engine
        .probe(&mut seen, OWNER, "/sessions/inputs/submit", json!({
            "session_id":&hot,"request_id":"send-to-archived",
            "input":{"kind":"message","text":"to an archived session"},"config":plain(),
        }), "SESSION_ARCHIVED", Some(StatusCode::BAD_REQUEST))
        .await;
    engine.shutdown().await;

    // ---- Bidirectional closure.
    let mut missing: Vec<&str> = Vec::new();
    let mut extra: Vec<&str> = Vec::new();
    for (code, _) in CATALOG {
        if !seen.contains(code) && !REMAINDER.contains(&code) {
            missing.push(code);
        }
    }
    for code in seen.iter() {
        if !CATALOG.iter().any(|(catalog, _)| catalog == code) {
            extra.push(code);
        }
    }
    assert!(
        missing.is_empty() && extra.is_empty(),
        "catalog closure violated: catalog codes without a provocation {missing:?}; \
         emitted codes outside the catalog {extra:?}"
    );
    for code in REMAINDER {
        assert!(
            !seen.contains(code),
            "{code} is pinned as unprovoked but the probes observed it"
        );
    }
}
