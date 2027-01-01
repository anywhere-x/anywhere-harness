// @proves SK-10
//! The engine face answers every error-code rejection with the HTTP status
//! pinned by the catalog: `semantic/specs/05-sdk/contracts/openapi.json`
//! (`x-errors.catalog`) and `semantic/specs/05-sdk/errors.md`. Sessions and
//! agents that do not exist are a request problem (400 with
//! `SESSION_NOT_FOUND` / `AGENT_NOT_FOUND` / `RUN_NOT_FOUND`), idempotency
//! conflicts are 400, and a Device that cannot be reached is 400 with a fixed
//! safety detail — 404 stays reserved for "no such route" and 503 for the
//! availability codes the catalog lists explicitly.
//!
//! This file pins the status column per provoked code over the whole catalog
//! (38 codes, `x-errors.catalog`). The bidirectional code closure (every code
//! provokable, no unregistered code) lives in `service_surface.rs`; the codes
//! that file provokes and this one does not keep their status pinned there:
//! `CONTEXT_TOO_LARGE`, `PAYLOAD_TOO_LARGE`, `RESOURCE_EXHAUSTED`, `RESULT_UNKNOWN`,
//! `DEVICE_UNSUPPORTED`, `NOT_A_DIRECTORY` (per-item row inside a 200
//! response), `SESSION_NOT_ARCHIVED` (needs the archive-delete-enabled
//! deployment), plus the two codes no harness can provoke:
//! `DEVICE_TLS_VERIFICATION_FAILED` for the reason `service_surface.rs`
//! gives, and `MODEL_CONFIG_REQUIRED`, which no Engine code path raises (a
//! message without configuration is rejected at the execution point as
//! `INVALID_CONFIG`). `ENGINE_UNAVAILABLE` is provoked here by a real Store
//! fault under the device entry (the `products` table renamed), so its 503
//! is pinned on the response.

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
use zeroize::Zeroizing;

const BUDGET: Duration = Duration::from_secs(60);
const OWNER: &str = "status-owner";
const OTHER: &str = "status-other";
const MAIN: &str = "m";

/// The catalog's (code, HTTP status) column, from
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

/// Catalog codes whose status this file does not pin; see the module comment.
const REMAINDER: [&str; 9] = [
    "CONTEXT_TOO_LARGE",
    "PAYLOAD_TOO_LARGE",
    "RESOURCE_EXHAUSTED",
    "RESULT_UNKNOWN",
    "DEVICE_UNSUPPORTED",
    "NOT_A_DIRECTORY",
    "SESSION_NOT_ARCHIVED",
    "DEVICE_TLS_VERIFICATION_FAILED",
    "MODEL_CONFIG_REQUIRED",
];

fn contract_status(code: &str) -> u16 {
    CATALOG
        .iter()
        .find(|(catalog, _)| *catalog == code)
        .unwrap_or_else(|| panic!("{code} must stay in the catalog"))
        .1
}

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
    held: Vec<Turn>,
}

impl Engine {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("status.db");
        let workspace_root = dir.path().join("workspace");
        fs::create_dir(&workspace_root).unwrap();
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let config = dir.path().join("engine.json");
        let profile_dir = dir.path().join("profile");
        fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "local_devices":"allow","allow_archive_delete":false,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${STATUS_FIXTURE_MASTER}"}]},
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
            .env("STATUS_FIXTURE_MASTER", master.as_str())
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
            .json(&json!({"product_id":OWNER,"name":"Status fixture"}))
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
            .json(&json!({"product_id":OTHER,"name":"Status other"}))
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

    async fn post_as(&self, product: &str, path: &str, body: Value) -> (StatusCode, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(self.token(product))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.json().await.unwrap())
    }

    async fn post_ok(&self, path: &str, body: Value) -> Value {
        let (status, value) = self.post_as(OWNER, path, body).await;
        assert!(status.is_success(), "{path}: {status} {value}");
        value
    }

    /// One status-contract probe: the response carries exactly this code with
    /// exactly the catalog status.
    async fn probe(
        &self,
        seen: &mut HashSet<&'static str>,
        product: &str,
        path: &str,
        body: Value,
        code: &'static str,
    ) {
        let (status, body) = self.post_as(product, path, body).await;
        let expected = StatusCode::from_u16(contract_status(code)).unwrap();
        assert_eq!(body["error"].as_str().or_else(|| body["error"]["code"].as_str()), Some(code), "{path}: expected {code}, got {status} {body}");
        assert_eq!(status, expected, "{path}: {code} must answer {expected}");
        seen.insert(code);
    }

    /// One status-contract probe with a raw (non-JSON) body, for multipart
    /// uploads.
    async fn probe_raw(
        &self,
        seen: &mut HashSet<&'static str>,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
        code: &'static str,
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
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        let expected = StatusCode::from_u16(contract_status(code)).unwrap();
        assert_eq!(body["error"].as_str().or_else(|| body["error"]["code"].as_str()), Some(code), "{path}: expected {code}, got {status} {body}");
        assert_eq!(status, expected, "{path}: {code} must answer {expected}");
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
                    "input":{"kind":"message","text":format!("status task {request_id}")},"config":config,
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

    async fn next_of(&mut self, name: &str) -> Turn {
        let wanted = json!(name);
        if let Some(index) = self.parked.iter().position(|turn| turn.request["model"] == wanted) {
            return self.parked.remove(index);
        }
        loop {
            let turn = timeout(BUDGET, self.turns.recv())
                .await
                .expect("model request arrives")
                .expect("mock still live");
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

fn local_workspace(root: &std::path::Path) -> Value {
    json!({
        "id":"status-workspace","path":root,
        "device":{"id":"status-local","type":"local","root":root},
    })
}

fn http_device(base_url: &str, sealed: Value) -> Value {
    json!({
        "id":"status-remote","type":"http","root":"/status",
        "base_url":base_url,"token":sealed,
    })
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

#[tokio::test]
async fn error_statuses_match_the_catalog() {
    let mut seen: HashSet<&'static str> = HashSet::new();
    let mut engine = Engine::start().await;
    let model_url = engine.model.url.clone();
    let plain = || config(&model_url, "status-main");

    // ---- Authentication: no credentials at all.
    let response = engine
        .client
        .post(format!("{}/sessions/create", engine.url))
        .json(&json!({"request_id":"status-anonymous"}))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert_eq!((status, body["error"]["code"].as_str().unwrap()),
        (StatusCode::UNAUTHORIZED, "UNAUTHORIZED"));
    seen.insert("UNAUTHORIZED");

    // ---- Routing: a path that is not a route keeps 404.
    let (status, body) = engine
        .post_as(OWNER, "/v1/definitely-not-a-route", json!({}))
        .await;
    assert_eq!((status, body["error"].as_str().unwrap()), (StatusCode::NOT_FOUND, "NOT_FOUND"));
    seen.insert("NOT_FOUND");

    // ---- The working session every later probe leans on.
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"status-main"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();

    // ---- The creation background: anything but a list of messages (SK-01).
    engine
        .probe(&mut seen, OWNER, "/sessions/create",
            json!({"request_id":"status-bad-background","background_messages":{"role":"user"}}),
            "INVALID_BACKGROUND")
        .await;

    // ---- Argument and config requirements.
    engine
        .probe(&mut seen, OWNER, "/sessions/timeline/read",
            json!({"session_id":&session,"agent_id":MAIN,"limit":101}),
            "INVALID_ARGUMENT")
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
        }), "INVALID_CONFIG")
        .await;

    // ---- Agent existence is observable on the agent-addressed timeline.
    engine
        .probe(&mut seen, OWNER, "/sessions/timeline/read", json!({
            "session_id":&session,"agent_id":"nobody",
        }), "AGENT_NOT_FOUND")
        .await;

    // ---- History: a run id this agent never had.
    engine
        .probe(&mut seen, OWNER, "/sessions/timeline/read",
            json!({"session_id":&session,"agent_id":MAIN,"run_id":"run-does-not-exist"}),
            "RUN_NOT_FOUND")
        .await;

    // ---- Same request id, different content: the retry conflict.
    let (status, conflict) = engine.post_as(OWNER, "/sessions/create",
        json!({"request_id":"status-main","main_agent_id":"different"})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["error"]["code"], "REQUEST_CONFLICT");
    seen.insert("REQUEST_CONFLICT");

    // ---- Identity: another product must not reach an authenticated session.
    let (status, foreign) = engine.post_as(OTHER, "/sessions/inputs/submit", json!({
        "session_id":&session,"request_id":"foreign-send",
        "input":{"kind":"message","text":"foreign product"},"config":plain(),
    })).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(foreign["error"]["code"], "SESSION_NOT_FOUND");
    engine.probe(&mut seen, OTHER, "/v1/sessions/subagents/stop", json!({
        "session_id":&session,"agent_id":MAIN,
    }), "FORBIDDEN").await;

    // ---- Fork boundaries: an unknown source session and an invalid checkpoint.
    engine
        .probe(&mut seen, OWNER, "/sessions/fork", json!({
            "session_id":"s-unknown-source","checkpoint_id":"cp-1","request_id":"fork-unknown",
        }),
        "SESSION_NOT_FOUND")
        .await;
    engine
        .probe(&mut seen, OWNER, "/sessions/fork", json!({
            "session_id":&session,"checkpoint_id":"cp-0","request_id":"fork-zero",
        }),
        "INVALID_ARGUMENT")
        .await;

    // ---- The single-target subagent entry rejects the main agent.
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/subagents/stop",
            json!({"session_id":&session,"agent_id":MAIN}),
            "NOT_A_SUBAGENT")
        .await;

    // ---- SK-08: an open block that never existed cannot be answered.
    engine
        .probe(&mut seen, OWNER, "/sessions/blocks/respond",
            json!({"session_id":&session,"block_id":"no-such-block",
                "response":{"kind":"approval","decision":"approved"}}),
            "BLOCK_NOT_FOUND")
        .await;

    // ---- INPUT_NOT_FOUND: withdraw an input a finished run has read in.
    let submitted = engine.post_ok("/sessions/inputs/submit", json!({
        "session_id": &session,
        "request_id": "consume-me",
        "input": {"kind":"message", "text":"Read this input"},
        "config": {
            "agent": {"name":"assistant", "model_policy":{"model_id":"fixture"}, "tools":[]},
            "models": [{
                "id":"fixture", "provider":"openai-responses", "name":"status-main",
                "base_url":&model_url, "context_window_tokens":32768, "max_tokens":1024,
                "input_types":["text/plain"], "default_thinking_level":"medium",
                "thinking_levels":[{"id":"medium"}]
            }],
            "permission": {"preset":"readonly"}
        },
    })).await;
    assert_eq!(submitted, json!({"request_id":"consume-me", "status":"accepted"}));
    let turn = engine.model.next_of("status-main").await;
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
    let hang = engine.model.next_of("status-main").await;
    engine.held.push(hang);
    engine.wait_status(&session, MAIN, "running").await;
    engine
        .probe(&mut seen, OWNER, "/sessions/rewind",
            json!({"session_id":&session,"request_id":"busy-rewind","checkpoint_id":rewind_checkpoint}),
            "AGENT_BUSY")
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
            "INVALID_ARGUMENT")
        .await;

    // ---- ARCHIVE_BLOCKED: an in-flight run blocks the archive.
    engine
        .deliver(&session, "open-delivery", plain())
        .await;
    let hang = engine.model.next_of("status-main").await;
    engine.held.push(hang);
    engine.wait_status(&session, MAIN, "running").await;
    let blocked = engine
        .post_as(OWNER, "/sessions/archive", json!({"session_id":&session,"request_id":"archive-running"}))
        .await;
    assert_eq!(blocked.0, StatusCode::BAD_REQUEST, "{blocked:?}");
    assert_eq!(blocked.1["error"]["code"], "ARCHIVE_BLOCKED");
    assert_eq!(blocked.1["error"]["details"], json!({
        "activity": "running", "pending_block_count": 0, "queued_input_count": 0,
    }));
    seen.insert("ARCHIVE_BLOCKED");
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
            "ARCHIVE_DELETE_DISABLED")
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
                "JOURNAL_FORMAT_UNSUPPORTED")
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
                "STORAGE_CORRUPTED")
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
    // log to fall back to (PROCESS_LOG_UNAVAILABLE). A target outside the
    // session answers AGENT_NOT_FOUND with the catalog status too.
    engine.writable_database().execute(
        "INSERT INTO background_process (session_id, agent_id, process_id, call_id,
             device_id, stable_device_id, runtime_instance_id, workspace_id, note, registered_at, product_id)
         VALUES (?1, ?2, 'logless-process', 'call-log', 'host-ref', NULL, NULL, NULL,
             'status fixture', ?3, ?4)",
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
            "PROCESS_NOT_FOUND")
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/processes/log",
            json!({"session_id":&session,"agent_id":MAIN,"process_id":"logless-process"}),
            "PROCESS_LOG_UNAVAILABLE")
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/sessions/processes/stop",
            json!({"session_id":"s-unknown","agent_id":MAIN,"process_id":"whatever"}),
            "AGENT_NOT_FOUND")
        .await;

    // ---- Device operation entries. The local device serves the file probes.
    let root = engine.workspace.clone();
    fs::write(root.join("hello.txt"), "status fixture").unwrap();
    fs::create_dir(root.join("subdir-must-be-directory")).unwrap();
    engine
        .probe(&mut seen, OWNER, "/v1/devices/probe",
            json!({"authorization_context_id":"status-context",
                "workspace":{"id":"w","path":root,"device":{
                "id":"banana","type":"banana","root":root}}}),
            "DEVICE_NOT_FOUND")
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"status-context","workspace":local_workspace(&root),"path":"missing.txt"}),
            "PATH_NOT_FOUND")
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"status-context","workspace":local_workspace(&root),"path":"subdir-must-be-directory"}),
            "NOT_A_FILE")
        .await;
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/mkdir",
            json!({"authorization_context_id":"status-context","workspace":local_workspace(&root),"path":"hello.txt"}),
            "PATH_EXISTS")
        .await;
    let boundary = "status-boundary-9271";
    engine
        .probe_raw(&mut seen, "/v1/devices/files/write",
            &format!("multipart/form-data; boundary={boundary}"),
            multipart(boundary,
                &json!({"authorization_context_id":"status-context",
                    "workspace":local_workspace(&root),"path":"hello.txt",
                    "request_id":"status-write-conflict","create_new":true}),
                b"overwritten"),
            "FILE_CONFLICT")
        .await;

    // ---- An HTTP device that refuses the connection is a 400 with a fixed
    // safety detail, not a 503: the request never reached the Device.
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = dead.local_addr().unwrap().port();
    drop(dead);
    let sealed = engine.seal_token("status-device-token");
    engine
        .probe(&mut seen, OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"status-context",
                "workspace":{"id":"w","path":"/status",
                "device":http_device(&format!("http://127.0.0.1:{dead_port}"), sealed)},
                "path":"whatever.txt"}),
            "DEVICE_UNREACHABLE")
        .await;

    // ---- ENGINE_UNAVAILABLE: a real Store fault under the device entry is
    // the Engine's own 503, not a Device the product should go and check
    // (A13/A14). With the `products` table renamed, the product authorization
    // snapshot fails before any Device work; the table is put back at once.
    engine
        .writable_database()
        .execute("ALTER TABLE products RENAME TO products_broken", [])
        .unwrap();
    let (status, unavailable) = engine
        .post_as(OWNER, "/v1/devices/files/read",
            json!({"authorization_context_id":"status-context","workspace":local_workspace(&root),"path":"hello.txt"}))
        .await;
    engine
        .writable_database()
        .execute("ALTER TABLE products_broken RENAME TO products", [])
        .unwrap();
    assert_eq!(unavailable["error"], "ENGINE_UNAVAILABLE", "{status} {unavailable}");
    assert_ne!(unavailable["error"], "DEVICE_UNAVAILABLE", "a Store fault involves no Device");
    let detail = unavailable["detail"].as_str().unwrap();
    assert!(detail.contains("authorization storage"), "{unavailable}");
    seen.insert("ENGINE_UNAVAILABLE");
    assert_eq!(status, StatusCode::from_u16(contract_status("ENGINE_UNAVAILABLE")).unwrap());

    // ---- SESSION_ARCHIVED: once archived, a hot-session operation such as
    // sending a message is refused before any fact is written (SK-07, AR-01).
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"status-archived"}))
        .await;
    let archived_session = created["session_id"].as_str().unwrap().to_owned();
    let archived = engine
        .post_ok("/sessions/archive", json!({"session_id":&archived_session,"request_id":"archive-idle"}))
        .await;
    assert_eq!(archived["status"], "archived");
    engine
        .probe(&mut seen, OWNER, "/sessions/inputs/submit", json!({
            "session_id":&archived_session,"request_id":"send-to-archived",
            "input":{"kind":"message","text":"to an archived session"},"config":plain(),
        }), "SESSION_ARCHIVED")
        .await;

    engine.shutdown().await;

    // ---- Closure of this file's coverage: every catalog code outside the
    // pinned remainder was provoked, and nothing outside the catalog appeared.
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
        "status coverage violated: catalog codes without a status probe {missing:?}; \
         emitted codes outside the catalog {extra:?}"
    );
    for code in REMAINDER {
        assert!(
            !seen.contains(code),
            "{code} is pinned as uncovered here but the probes observed it"
        );
    }
}
