// @proves SK-09 SK-10
// @scenario cross-product-mutation-rejected@94a4924b26747a4b
// @scenario auth-failures@74d4c20ff458e1b3
// @scenario product-tenant-subject-boundary@3cdd957c5378aac2
// @scenario p0-first-message-observation@6e8064a90a9012f0
// @scenario runtime-deployment-isomorphism@a67d8c9f83ff2cce
// @scenario p0-sealed-model-catalog@bfc3caaff089a9dc
//! Cross-product mutation rejection: product B's valid JWT must not write any
//! persistent fact of product A's session, and a forged `caller` field in the
//! request body must not change the ownership judgment (SK-09). Same-product
//! controls succeed under the ordinary rules and land their normal facts
//! (SK-10).
//!
//! Nine `/v1/sessions/*` mutations are exercised against a real engine process
//! with signed product JWTs for two registered products, a scripted
//! openai-responses peer, and a full-row digest of every persistent fact table
//! taken around each rejected request.
//!
//! Contract notes versus the archived Python reference (this file follows the
//! current semantic specs):
//! - The Rust wire contract rejects unknown body fields, so a forged `caller`
//!   is refused as 400 `INVALID_ARGUMENT` before any ownership logic runs. The
//!   ownership judgment still comes from the JWT only, which is what SK-09
//!   pins; the reference expected the ownership rejection code because its
//!   wire contract still accepted a `caller` field.
//! - Cross-product rejections surface as 403 `FORBIDDEN` (stop, subagent stop,
//!   withdraw, resolve, approve) or as an invisible-target code (rewind and
//!   abandon report `AGENT_NOT_FOUND`, archive and unarchive report 400
//!   `SESSION_NOT_FOUND`) — the scenario admits "403 FORBIDDEN 或目标不可见".

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use session_events::SessionEvents;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    fs,
    process::Stdio,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::{Client, StatusCode};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rand::rngs::OsRng;
use rsa::{
    Oaep, RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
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
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

const BUDGET: Duration = Duration::from_secs(40);
const PRODUCT_A: &str = "qa-cross-a";
const PRODUCT_B: &str = "qa-cross-b";
const MAIN: &str = "m";
const FORGED_CALLER: &str = "qa-cross-a";

/// Persistent fact tables whose contents must not change across a rejected
/// request. `products` (registration), `device_endpoint_*` (connection
/// bookkeeping) and `lease` (runtime scheduling renewals) are intentionally
/// excluded: the scenario pins facts (流水、inbox、视图、archive_block、
/// background_process、投递), not lease heartbeats.
const FACT_TABLES: [&str; 9] = [
    "journal",
    "inbox",
    "view_agent",
    "view_timeline",
    "view_tool_state",
    "view_context",
    "background_process",
    "delivery_outbox",
    "archive_block",
];

fn model(base_url: &str, name: &str) -> Value {
    json!({"id":name,"provider":"openai-responses","name":name,"base_url":base_url,"timeout_s":60,"max_retries":0})
}

/// Emit the SDK `sealValue` transport envelope (CF-17: `AH2\0` + RSA-OAEP-SHA256
/// wrapped AES-256-GCM key + nonce + ciphertext + tag, AAD `AH2\0`) for a
/// synthetic value under the fixture's shared transport key.
fn seal(transport: &RsaPrivateKey, text: &str) -> Value {
    const MAGIC: &[u8] = b"AH2\0";
    let data_key = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let public = RsaPublicKey::from(transport);
    let wrapped = public.encrypt(&mut OsRng, Oaep::new::<Sha256>(), data_key.as_slice()).unwrap();
    let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, data_key.as_slice()).unwrap());
    let mut ciphertext = Zeroizing::new(text.as_bytes().to_vec());
    aes.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(MAGIC), &mut *ciphertext)
        .unwrap();
    let mut wire = MAGIC.to_vec();
    wire.extend(wrapped);
    wire.extend(nonce);
    wire.extend_from_slice(&ciphertext);
    json!({"$enc": URL_SAFE_NO_PAD.encode(wire)})
}

struct Engine {
    _dir: TempDir,
    child: Child,
    url: String,
    client: Client,
    keys: BTreeMap<String, RsaPrivateKey>,
    /// The fixture transport identity every child engine shares, so tests can
    /// emit SDK-shaped `$enc` envelopes the child can open.
    transport: RsaPrivateKey,
    db_path: std::path::PathBuf,
    workspace: std::path::PathBuf,
    model: MockModel,
    /// Turns withheld on purpose so their Runs stay in flight.
    held: Vec<Turn>,
}

impl Engine {
    async fn start() -> Self {
        Self::start_with(None, true).await
    }

    /// `master` is a synthetic 256-bit key; `None` starts a deployment without a
    /// master keyring (the `single` default), which must refuse `$enc` at the
    /// closed-list positions (CF-17) rather than downgrade them to plaintext.
    /// `devices` turns on the fixture Local Device; the sealed-catalogue cases
    /// need no device and mirror the product smoke's device-less deployment.
    async fn start_with_master(master: Option<[u8; 32]>) -> Self {
        Self::start_with(master, false).await
    }

    async fn start_with(master: Option<[u8; 32]>, devices: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("cross-product.db");
        let workspace_root = dir.path().join("workspace");
        fs::create_dir(&workspace_root).unwrap();
        let config = dir.path().join("engine.json");
        let profile_dir = dir.path().join("profile");
        let mut server = json!({"deployment_mode":"single","host":"127.0.0.1","port":0,
                "allow_archive_delete":true,
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM});
        if devices {
            server["local_devices"] = json!("allow");
            // POSIX Local Bash requires the existing unrestricted host scope.
            // On Windows authorize only this fixture, including the private
            // Device temp directory it creates under TEMP.
            let host_root = if cfg!(windows) { dir.path() } else { std::path::Path::new("/") };
            server["local_runtime"] = json!({"profile_dir":profile_dir,
                "device_executable":fixture_device_binary::device_binary(),"scope":{
                "operations":["capabilities","file.stat","file.list","file.read",
                    "file.write","file.mkdir","file.delete","file.move","exec","exec.log","exec.yield",
                    "process.status","process.log","process.wait","process.terminate"],
                "read_roots":[host_root],"write_roots":[host_root],"deny_roots":[],"allow_unsandboxed":false}});
        } else {
            server["local_devices"] = json!("deny");
        }
        if master.is_some() {
            server["master_keys"] = json!({"active":"fixture", "keys":[{
                "kid":"fixture", "key":"${SEALED_CATALOG_FIXTURE_MASTER}",
            }]});
        }
        fs::write(&config, json!({
            "server":server,
            "components":{
                "store":{"type":"sqlite","config":{"path":database}},
                "message_bus":{"type":"in_process"},
            },
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        if cfg!(windows) {
            command.env("TEMP", dir.path()).env("TMP", dir.path()).env("USERPROFILE", dir.path());
        }
        if let Some(master) = master {
            command.env("SEALED_CATALOG_FIXTURE_MASTER", base64::engine::general_purpose::STANDARD.encode(master));
        }
        let mut child = command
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
        let mut keys = BTreeMap::new();
        for product in [PRODUCT_A, PRODUCT_B] {
            let registered: Value = client
                .post(format!("{url}/v1/products"))
                .json(&json!({"product_id":product,"name":"Cross product fixture"}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(registered["product_id"], product);
            keys.insert(
                product.to_owned(),
                RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap())
                    .unwrap(),
            );
        }
        let engine = Self {
            _dir: dir,
            child,
            url,
            client,
            keys,
            transport: RsaPrivateKey::from_pkcs8_pem(
                <fixture_transport_key::FixtureTransportKey as AsRef<std::ffi::OsStr>>::as_ref(
                    &fixture_transport_key::TRANSPORT_KEY_PEM,
                )
                .to_str()
                .expect("fixture transport PEM is UTF-8"),
            ).unwrap(),
            db_path: database,
            workspace: workspace_root,
            model: MockModel::start().await,
            held: Vec::new(),
        };
        engine
    }

    fn token(&self, product: &str) -> String {
        let key = self.keys.get(product).unwrap_or_else(|| panic!("key for {product}")).clone();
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

    async fn post_as(&self, token: &str, path: &str, body: Value) -> (StatusCode, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.json().await.unwrap())
    }

    async fn post_ok(&self, path: &str, body: Value) -> Value {
        let (status, value) = self.post_as(&self.token(PRODUCT_A), path, body).await;
        assert!(status.is_success(), "{path}: {status} {value}");
        value
    }

    async fn subscribe(&self, session: &str, cursor: &Value) -> SessionEvents {
        SessionEvents::subscribe(&self.client, &self.url, &self.token(PRODUCT_A), session, cursor, BUDGET).await
    }

    /// B's own valid JWT, optionally with a forged `caller` in the body.
    async fn post_b(&self, path: &str, body: Value, forged: bool) -> (StatusCode, Value) {
        let mut body = body;
        if forged {
            body["caller"] = json!(FORGED_CALLER);
        }
        self.post_as(&self.token(PRODUCT_B), path, body).await
    }

    fn database(&self) -> Connection {
        let db = Connection::open_with_flags(&self.db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
    }

    /// A read-write connection for arranging fixture preconditions the HTTP
    /// surface cannot build (registration rows).
    fn writable_database(&self) -> Connection {
        let db = Connection::open(&self.db_path).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
    }

    /// Keep the scheduler from reading a queued input before the fixture has observed it.
    fn hold_input(&self, session: &str) {
        self.hold_input_of(session, MAIN);
    }

    fn hold_input_of(&self, session: &str, agent: &str) {
        self.writable_database().execute(
            "INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
             SELECT product_id, session_id, agent_id, 'fixture-hold', 'fixture', unixepoch('subsec') + 120
             FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            [session, agent],
        ).unwrap();
    }

    fn release_input(&self, session: &str) {
        assert_eq!(self.release_input_of(session, MAIN), 1);
    }

    fn release_input_of(&self, session: &str, agent: &str) -> usize {
        self.writable_database().execute(
            "DELETE FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND token = 'fixture-hold'",
            [session, agent],
        ).unwrap()
    }

    /// Content digest of one fact table: every row's every column in a total
    /// order. A rejected request must leave this unchanged.
    fn table_digest(db: &Connection, table: &str) -> String {
        let columns: Vec<String> = db
            .prepare(&format!("PRAGMA table_info(\"{table}\")"))
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let order = columns
            .iter()
            .map(|name| format!("\"{}\" COLLATE BINARY", name.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(",");
        let mut statement = db
            .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY {order}"))
            .unwrap();
        let mut rows = statement.query([]).unwrap();
        let mut digest = Sha256::new();
        let mut count = 0u64;
        while let Some(row) = rows.next().unwrap() {
            count += 1;
            for index in 0..columns.len() {
                match row.get_ref(index).unwrap() {
                    rusqlite::types::ValueRef::Null => digest.update(b"N"),
                    rusqlite::types::ValueRef::Integer(value) => {
                        digest.update(b"I");
                        digest.update(&value.to_be_bytes());
                    }
                    rusqlite::types::ValueRef::Real(value) => {
                        digest.update(b"R");
                        digest.update(&value.to_be_bytes());
                    }
                    rusqlite::types::ValueRef::Text(value) => {
                        digest.update(b"T");
                        digest.update(value);
                    }
                    rusqlite::types::ValueRef::Blob(value) => {
                        digest.update(b"B");
                        digest.update(&value.len().to_be_bytes());
                        digest.update(value);
                    }
                }
                digest.update(&[0x1f]);
            }
            digest.update(&[0x1e]);
        }
        digest.update(&count.to_be_bytes());
        format!("{:x}", digest.finalize())
    }

    fn snapshot(&self) -> BTreeMap<String, String> {
        let db = self.database();
        FACT_TABLES
            .into_iter()
            .map(|table| (table.to_owned(), Self::table_digest(&db, table)))
            .collect()
    }

    fn count(&self, sql: &str, params: impl rusqlite::Params) -> i64 {
        self.database()
            .query_row(sql, params, |row| row.get(0))
            .unwrap()
    }


    fn seqs(&self, sql: &str, params: impl rusqlite::Params) -> Vec<i64> {
        self.database()
            .prepare(sql)
            .unwrap()
            .query_map(params, |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Wait for a persisted fact (poll durable rows, never transient flags).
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
        .unwrap_or_else(|_| {
            let db = self.database();
            let last: Option<String> = db.query_row(
                "SELECT content FROM journal WHERE type = 'tool.ended' ORDER BY rowid DESC LIMIT 1",
                [], |row| row.get(0),
            ).ok();
            panic!("engine never persisted {description}; last tool outcome: {last:?}")
        })
    }

    /// Wait until the main agent's persisted view row reports `status`.
    async fn wait_status(&self, session: &str, status: &str) {
        self.eventually(&format!("main agent status {status}"), |db| {
            let current: String = db
                .query_row(
                    "SELECT status FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
                    [session, MAIN],
                    |row| row.get(0),
                )
                .ok()?;
            (current == status).then_some(())
        })
        .await;
    }

    /// Wait until a journal kind appears for the main agent.
    async fn wait_fact(&self, session: &str, kind: &str) -> Value {
        self.eventually(&format!("{kind} fact"), |db| {
            let raw: Option<String> = db
                .query_row(
                    "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
                     AND type = ?3 ORDER BY seq DESC LIMIT 1",
                    [session, MAIN, kind],
                    |row| row.get(0),
                )
                .ok();
            raw.map(|raw| serde_json::from_str(&raw).unwrap())
        })
        .await
    }

    /// Wait until the journal stops moving, so in-flight runs do not race the
    /// snapshot comparison.
    async fn quiesce(&self, session: &str) {
        timeout(BUDGET, async {
            let mut previous = -1i64;
            loop {
                let current = self.count(
                    "SELECT COUNT(*) FROM journal WHERE session_id = ?1",
                    [session],
                );
                if current == previous {
                    return;
                }
                previous = current;
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn drain_deliveries(&self, session: &str) {
        self.eventually("delivery outbox to drain", |db| {
            let pending: i64 = db
                .query_row(
                    "SELECT COUNT(*) FROM delivery_outbox WHERE session_id = ?1",
                    [session],
                    |row| row.get(0),
                )
                .unwrap();
            (pending == 0).then_some(())
        })
        .await;
    }

    async fn submit_message(&self, session: &str, request_id: &str, config: Value) {
        let receipt = self
            .post_ok(
                "/sessions/inputs/submit",
                json!({
                    "session_id":session,"request_id":request_id,
                    "input":{"kind":"message","text":format!("fixture task {request_id}")},"config":config,
                }),
            )
            .await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":request_id}));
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
    /// The outbound `Authorization` header exactly as the Mock received it.
    authorization: Option<String>,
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

    /// The next turn of the given model, identified by the wire request. Turns
    /// of the other model park until their own selector runs.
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
    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let (reply, events) = mpsc::channel(4);
    sender
        .send(Turn { request: serde_json::from_slice(&body).unwrap(), authorization, reply })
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
    fn tool(self, call: &str, name: &str, arguments: &Value) {
        self.reply
            .try_send(event("response.output_item.done", json!({
                "output_index":0,"item":{
                    "type":"function_call","call_id":call,"name":name,"arguments":arguments.to_string(),
                },
            })))
            .unwrap();
        self.complete();
    }

    fn preview(&self, text: &str) {
        self.reply
            .try_send(event("response.output_text.delta", json!({"delta":text})))
            .unwrap();
    }

    fn finish(self, text: &str) {
        self.preview(text);
        self.complete();
    }

    fn complete(self) {
        self.reply
            .try_send(event("response.completed", json!({"response":{"status":"completed"}})))
            .unwrap();
    }
}

/// One rejected pair (plain + forged caller) must leave every fact table
/// byte-identical. The plain call carries B's valid JWT and hits the ownership
/// gate; the forged call additionally carries a `caller` claim, which the wire
/// contract refuses outright as an unknown field — either way the ownership
/// judgment comes from the JWT alone (SK-09).
async fn assert_rejected(engine: &Engine, path: &str, body: Value, expected: &str, context: &str) {
    let before = engine.snapshot();
    let (status, value) = engine.post_b(path, body.clone(), false).await;
    assert_rejection(status, &value, expected, context);
    let (status, value) = engine.post_b(path, body, true).await;
    assert_eq!(
        value["error"], "INVALID_ARGUMENT",
        "{context} with forged caller: {status} {value}"
    );
    assert_eq!(status, StatusCode::BAD_REQUEST, "{context} with forged caller");
    let after = engine.snapshot();
    let changed: Vec<&str> = FACT_TABLES
        .iter()
        .copied()
        .filter(|table| before[*table] != after[*table])
        .collect();
    assert!(
        changed.is_empty(),
        "{context}: cross-product request changed fact tables {changed:?}"
    );
}

fn assert_rejection(status: StatusCode, body: &Value, expected: &str, context: &str) {
    assert_eq!(
        body["error"], expected,
        "{context}: expected {expected}, got {status} {body}"
    );
    if expected == "FORBIDDEN" {
        assert_eq!(status, StatusCode::FORBIDDEN, "{context}");
    } else if expected == "SESSION_NOT_FOUND" || expected == "AGENT_NOT_FOUND" {
        // The catalog pins invisible targets and unknown sessions to 400;
        // 404 stays reserved for "no such route".
        assert_eq!(status, StatusCode::BAD_REQUEST, "{context}");
    }
}

fn catalog_submission(session: &str, model_url: &str) -> Value {
    json!({
        "session_id": session,
        "request_id": "input-1",
        "input": {"kind":"message", "text":"Fixture first message"},
        "config": {
            "agent": {"name":"assistant", "model_policy":{"model_id":"fixture-catalog"}, "tools":[]},
            "models": [{"id":"fixture-catalog", "provider":"openai-responses", "name":"fixture-wire-model",
                "base_url":model_url, "context_window_tokens":32768, "max_tokens":1024, "input_types":["text/plain"],
                "default_thinking_level":"medium", "thinking_levels":[{"id":"medium"}]}],
            "permission": {"preset":"readonly"}
        }
    })
}

#[tokio::test]
async fn session_submission_applies_a_recursive_config_patch_to_the_committed_config() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"patch-session"})).await;
    let session = created["session_id"].as_str().unwrap();
    let path = "/sessions/inputs/submit";
    let full = catalog_submission(session, &engine.model.url);
    engine.post_ok(path, full.clone()).await;
    engine.model.next_of("fixture-wire-model").await.finish("initial reply");
    assert_eq!(engine.wait_fact(session, "run.ended").await["outcome"], "completed");

    let mut ambiguous = full;
    ambiguous["config_patch"] = json!({"agent":{"label":"Updated label"}});
    let (status, rejected) = engine.post_as(&engine.token(PRODUCT_A), path, ambiguous).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(rejected["error"]["code"], "INVALID_ARGUMENT");

    let patch = json!({
        "session_id": session,
        "request_id": "patch-input",
        "input": {"kind":"message", "text":"Continue with the previous model"},
        "config_patch": {"agent":{"label":"Updated label"}}
    });
    assert_eq!(engine.post_ok(path, patch).await,
        json!({"request_id":"patch-input", "status":"accepted"}));
    let call = engine.model.next_of("fixture-wire-model").await;
    assert!(call.request["input"].to_string().contains("Continue with the previous model"));
    let admitted = engine.wait_fact(session, "input.received").await;
    assert_eq!(admitted["request_id"], "patch-input");
    assert_eq!(admitted["config_patch"], json!({"agent":{"label":"Updated label"}}));
    call.finish("patched reply");
    engine.shutdown().await;
}

#[tokio::test]
async fn a_pending_image_retry_keeps_the_first_input_without_contacting_a_device() {
    let engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"image-retry"})).await;
    let session = created["session_id"].as_str().unwrap();
    engine.hold_input_of(session, MAIN);
    let path = "/sessions/inputs/submit";
    let first = catalog_submission(session, &engine.model.url);
    let receipt = engine.post_ok(path, first).await;
    let read = || engine.post_ok("/sessions/timeline/read", json!({"session_id": session}));
    let before = read().await;
    assert_eq!(before["snapshot"]["queued_inputs"].as_array().unwrap().len(), 1);

    let retry = json!({
        "session_id":session, "request_id":"input-1",
        "input":{"kind":"message","text":"","images":[{
            "media_type":"image/png",
            "data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"
        }]}
    });
    assert_eq!(engine.post_ok(path, retry).await, receipt);
    assert_eq!(read().await, before);
    engine.shutdown().await;
}

#[tokio::test]
async fn explicit_compaction_submission_keeps_its_request_identity_and_instruction() {
    let engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"compact-session"})).await;
    let session = created["session_id"].as_str().unwrap();
    let submit = "/sessions/inputs/submit";
    let initial = catalog_submission(session, &engine.model.url);
    let instruction = "Keep the decision.\n  Preserve spacing.  ";
    let mut request = json!({
        "session_id":session, "request_id":"compact-once",
        "input":{"kind":"compact","instruction":instruction},
        "config":initial["config"],
    });

    request["input"]["instruction"] = Value::Null;
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), submit, request.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "INVALID_ARGUMENT");

    request["input"]["instruction"] = json!(instruction);
    let (status, error) = engine.post_as(&engine.token(PRODUCT_B), submit, request.clone()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"]["code"], "SESSION_NOT_FOUND");

    let timeline = "/sessions/timeline/read";
    let opening = engine.post_ok(timeline, json!({"session_id":session})).await;
    let mut events = engine.subscribe(session, &opening["observation_cursor"]).await;
    events.until(|event, _| event == "live_snapshot").await;
    assert_eq!(engine.post_ok(submit, request).await,
        json!({"request_id":"compact-once","status":"accepted"}));
    let fact = engine.wait_fact(session, "input.received").await;
    assert_eq!(fact["request_id"], "compact-once");
    assert_eq!(fact["input"], json!({"kind":"compact","instruction":instruction}));
    assert_eq!(fact["compaction_intent"], true);
    assert!(fact.get("into_model_input").is_none());
    assert!(fact.get("messages").is_none());

    let is_outcome = |item: &Value| {
        item["kind"] == "context.compaction" && item["request_id"] == "compact-once"
    };
    let (_, update) = events.until(|event, frame| {
        event == "update" && frame["upsert_items"].as_array()
            .is_some_and(|items| items.iter().any(is_outcome))
    }).await;
    let streamed = update["upsert_items"].as_array().unwrap().iter().find(|item| is_outcome(item)).unwrap();
    assert_eq!(streamed["outcome"], "skipped");
    assert_eq!(streamed["reason"], "Context fits within the reserve budget. Compaction was skipped.");
    assert!(streamed.get("instruction").is_none());
    let page = engine.post_ok(timeline, json!({"session_id":session,"run_id":streamed["run_id"]})).await;
    assert!(page["items"].as_array().unwrap().contains(streamed));

    drop(events);
    engine.shutdown().await;
}

#[tokio::test]
async fn explicit_compaction_requests_finish_in_arrival_order_during_a_run() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"compact-in-order"})).await;
    let session = created["session_id"].as_str().unwrap();
    let submit = "/sessions/inputs/submit";
    engine.post_ok(submit, catalog_submission(session, &engine.model.url)).await;
    let model = engine.model.next_of("fixture-wire-model").await;
    for (id, instruction) in [("first-compact", "First instruction"), ("second-compact", "Second instruction")] {
        assert_eq!(engine.post_ok(submit, json!({
            "session_id":session, "request_id":id, "input":{"kind":"compact","instruction":instruction}
        })).await, json!({"request_id":id,"status":"accepted"}));
    }
    model.finish("reply to the original question");
    engine.wait_fact(session, "run.ended").await;

    let db = engine.database();
    let journal = db.prepare(
        "SELECT type, json_extract(content, '$.request_id'), json_extract(content, '$.outcome')
         FROM journal WHERE session_id = ?1 AND
         (json_extract(content, '$.input.kind') = 'compact' OR type = 'context.compaction')
         ORDER BY seq",
    ).unwrap().query_map([session], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?))
    }).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(journal, [
        ("input.received".into(), "first-compact".into(), None),
        ("context.compaction".into(), "first-compact".into(), Some("skipped".into())),
        ("input.received".into(), "second-compact".into(), None),
        ("context.compaction".into(), "second-compact".into(), Some("skipped".into())),
    ]);
    engine.shutdown().await;
}

#[tokio::test]
async fn config_update_applies_while_idle_without_starting_a_run() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"idle-config"})).await;
    let session = created["session_id"].as_str().unwrap();
    let submit = "/sessions/inputs/submit";
    let initial = catalog_submission(session, &engine.model.url);
    let opening = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let mut events = engine.subscribe(session, &opening["observation_cursor"]).await;
    events.until(|event, _| event == "live_snapshot").await;
    let request = json!({
        "session_id":session, "request_id":"configure", "input":{"kind":"config_update"},
        "config":initial["config"]
    });
    assert_eq!(engine.post_ok(submit, request).await,
        json!({"request_id":"configure","status":"accepted"}));
    let (_, configured) = events.until(|event, payload| {
        event == "update" && payload["snapshot"]["agents"][0]["config_request_id"] == "configure"
    }).await;
    assert_eq!(configured["snapshot"]["activity"], "idle");
    assert_eq!(configured["snapshot"]["queued_inputs"], json!([]));
    drop(events);
    let fact = engine.wait_fact(session, "input.received").await;
    assert_eq!(fact["input"]["kind"], "config_update");
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND run_id IS NOT NULL", [session]), 0);
    assert_eq!(engine.count("SELECT count(*) FROM view_context WHERE session_id = ?1", [session]), 0);
    let page = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    assert_eq!(page["snapshot"]["activity"], "idle");
    assert_eq!(page["snapshot"]["agents"][0]["config_request_id"], "configure");
    engine.post_ok(submit, json!({
        "session_id":session, "request_id":"after-config",
        "input":{"kind":"message","text":"Use the saved model"}
    })).await;
    engine.model.next_of("fixture-wire-model").await.finish("configured reply");
    assert_eq!(engine.wait_fact(session, "run.ended").await["outcome"], "completed");
    engine.shutdown().await;
}

#[tokio::test]
// @scenario sdk-agent-edges@5ad88bc977c63358
async fn stopping_an_old_run_leaves_the_next_run_active() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({
        "request_id":"stop-by-run", "main_agent_id":"custom-main"
    })).await;
    let session = created["session_id"].as_str().unwrap();
    let submit = "/sessions/inputs/submit";
    let stop = "/sessions/stop";
    let (status, error) = engine.post_as(
        &engine.token(PRODUCT_A),
        submit,
        catalog_submission("missing-session", &engine.model.url),
    ).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"]["code"], "SESSION_NOT_FOUND");
    engine.post_ok(submit, catalog_submission(session, &engine.model.url)).await;
    let first_call = engine.model.next_of("fixture-wire-model").await;
    let first = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let first_run = first["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    let command = json!({"session_id": session, "run_id": first_run});
    let (status, error) = engine.post_as(&engine.token(PRODUCT_B), stop, command.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "SESSION_NOT_FOUND");
    assert_eq!(engine.post_ok(stop, command.clone()).await,
        json!({"run_id":first_run, "status":"accepted"}));
    assert_eq!(engine.post_ok(stop, command.clone()).await,
        json!({"run_id":first_run, "status":"not_active"}));
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND run_id = ?2 AND type = 'run.ended' AND json_extract(content, '$.outcome') = 'interrupted'", [session, first_run]), 1);
    drop(first_call);

    engine.post_ok(submit, json!({
        "session_id": session, "request_id": "second",
        "input":{"kind":"message","text":"Keep this Run active"}
    })).await;
    let second_call = engine.model.next_of("fixture-wire-model").await;
    let second = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let second_run = second["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    assert_ne!(first_run, second_run);
    assert_eq!(engine.post_ok(stop, command).await,
        json!({"run_id":first_run, "status":"not_active"}));
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND run_id = ?2 AND type = 'run.ended'", [session, second_run]), 0);
    second_call.finish("second Run completed");
    engine.eventually("second Run completed", |db| {
        db.query_row(
            "SELECT 1 FROM journal WHERE session_id = ?1 AND run_id = ?2 AND type = 'run.ended' AND json_extract(content, '$.outcome') = 'completed'",
            [session, second_run], |_| Ok(()),
        ).ok()
    }).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn session_submission_without_config_uses_the_committed_declaration() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"inherit-session"})).await;
    let session = created["session_id"].as_str().unwrap();
    let path = "/sessions/inputs/submit";
    let mut message = json!({
        "session_id": session,
        "request_id": "no-baseline",
        "input": {"kind":"message", "text":"Message without an effective configuration"}
    });
    assert_eq!(engine.post_ok(path, message.clone()).await["status"], "accepted");
    assert_eq!(engine.wait_fact(session, "input.rejected").await["request_id"], "no-baseline");
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.started'", [session]), 0);

    engine.post_ok(path, catalog_submission(session, &engine.model.url)).await;
    engine.model.next_of("fixture-wire-model").await.finish("initial reply");
    assert_eq!(engine.wait_fact(session, "run.ended").await["outcome"], "completed");

    message["request_id"] = json!("use-baseline");
    message["input"]["text"] = json!("Continue without restating the configuration");
    assert_eq!(engine.post_ok(path, message).await["status"], "accepted");
    let call = engine.model.next_of("fixture-wire-model").await;
    assert!(call.request["input"].to_string().contains("Continue without restating the configuration"));
    let admitted = engine.wait_fact(session, "input.received").await;
    assert_eq!(admitted["request_id"], "use-baseline");
    assert!(admitted.get("config").is_none());
    assert!(admitted.get("config_patch").is_none());
    call.finish("reply using the committed configuration");
    engine.shutdown().await;
}

#[tokio::test]
async fn next_generation_first_message_uses_its_catalog_model_and_persists_the_reply() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"first-message"})).await;
    let session = created["session_id"].as_str().unwrap();
    let first_page = engine.post_ok("/sessions/timeline/read", json!({"session_id": session})).await;
    assert_eq!(first_page["snapshot"], json!({
        "session_id":session, "lifecycle":"active", "activity":"idle", "main_agent_id":"m", "agent_id":"m",
        "rev":1,
        "agents":[{"agent_id":"m","rev":1,"status":"idle","suspended":false,"stage":null,"tool_sources":[],"inherited_subagents":[],"context_usage":null}], "subagents":[], "subagents_rev":0, "queued_inputs":[], "pending_blocks":[],
        "status_summary":{"rev":1,"agent_rev":1,"working":false,"last_completed":null,"last_outcome":null,"last_activity_at":null,"attention":[]}
    }));
    assert_eq!(first_page["items"], json!([]));
    assert_eq!(first_page["before"], Value::Null);
    let path = "/sessions/inputs/submit";
    let submission = catalog_submission(session, &engine.model.url);
    let (status, _) = engine.post_as(&engine.token(PRODUCT_B), path, submission.clone()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(engine.count("SELECT count(*) FROM inbox", []), 0);

    let mut unsealed = submission.clone();
    unsealed["config"]["models"][0]["api_key"] = json!("fixture-plaintext-key");
    let (status, rejected_at_entry) = engine.post_as(&engine.token(PRODUCT_A), path, unsealed).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(rejected_at_entry["error"]["code"], "INVALID_CONFIG");
    assert!(!rejected_at_entry.to_string().contains("fixture-plaintext-key"));
    assert_eq!(engine.count("SELECT count(*) FROM inbox", []), 0);
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1", [session]), 1);

    let mut invalid = submission.clone();
    invalid["request_id"] = json!("bad-model-reference");
    invalid["config"]["agent"]["model_policy"]["model_id"] = json!("not-in-catalog");
    assert_eq!(engine.post_ok(path, invalid).await,
        json!({"request_id":"bad-model-reference", "status":"accepted"}));
    let rejected = engine.wait_fact(session, "input.rejected").await;
    assert_eq!(rejected["request_id"], "bad-model-reference");
    assert_eq!(rejected["kind"], "message");
    assert_eq!(rejected["error"]["code"], "INVALID_CONFIG");
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.started'", [session]), 0);
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [session]), 0);
    assert_eq!(engine.count("SELECT count(*) FROM lease WHERE session_id = ?1", [session]), 0);

    let before_enqueue = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let mut opening = engine.subscribe(session, &before_enqueue["observation_cursor"]).await;
    let (id, _) = opening.until(|event, _| event == "live_snapshot").await;
    assert!(id.is_none(), "opening preview must not advance the cursor");
    drop(opening);

    // A fixture lease stops both wake delivery and the scheduler's sweep from
    // racing the observation of the durable queue. The model is released only
    // after the client has resumed from the position before admission.
    engine.hold_input(session);
    let receipt = engine.post_ok(path, submission.clone()).await;
    assert_eq!(receipt, json!({"request_id":"input-1", "status":"accepted"}));
    assert_eq!(engine.post_ok(path, submission.clone()).await, receipt);
    let mut changed = submission.clone();
    changed["input"]["text"] = json!("This pending retry must not replace the first message");
    assert_eq!(engine.post_ok(path, changed).await, receipt);
    let mut events = engine.subscribe(session, &before_enqueue["observation_cursor"]).await;
    assert!(events.until(|event, _| event == "live_snapshot").await.0.is_none());
    let (queued_cursor, queued) = events.until(|event, data| {
        event == "update" && data["snapshot"]["queued_inputs"].as_array().is_some_and(|items| !items.is_empty())
    }).await;
    assert!(queued_cursor.is_some());
    assert_eq!(queued["snapshot"]["activity"], "idle");
    let queued_inputs = queued["snapshot"]["queued_inputs"].as_array().unwrap();
    assert_eq!(queued_inputs.len(), 1);
    assert_eq!(queued_inputs[0]["request_id"], "input-1");
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [session]), 1);
    engine.release_input(session);
    let call = engine.model.next_of("fixture-wire-model").await;
    assert!(call.request["input"].to_string().contains("Fixture first message"));
    let (run_cursor, running) = events.until(|event, data| {
        event == "update" && data["snapshot"]["activity"] == "running"
    }).await;
    let run_id = running["snapshot"]["agents"][0]["run_id"].as_str().unwrap().to_owned();
    assert_eq!(running["snapshot"]["queued_inputs"], json!([]));
    assert_eq!(running["snapshot"]["agents"][0]["model_id"], "fixture-catalog");
    assert_eq!(running["snapshot"]["agents"][0]["model"], json!({
        "id":"fixture-catalog", "name":"fixture-wire-model",
        "provider":"openai-responses", "thinking_level":"medium"
    }));
    assert_eq!(running["snapshot"]["agents"][0]["config_request_id"], "input-1");
    assert!(running["snapshot"]["agents"][0]["context_usage"]["used"].is_u64());
    let started_items = running["upsert_items"].as_array().unwrap();
    let started_card = started_items.iter().find(|item| item["kind"] == "run").unwrap();
    assert_eq!(started_card["idx"], 0);
    assert!(started_card["seq"].as_u64().is_some_and(|seq| seq > 0));
    assert!(started_items.iter().any(|item| {
        item["kind"] == "input" && item["run_id"] == run_id && item["request_id"] == "input-1"
    }));
    call.preview("Fixture formal ");
    let (preview_cursor, preview) = events.until(|event, data| {
        event == "live" && data["op"]["put"]["item"]["kind"] == "assistant_text"
    }).await;
    assert!(preview_cursor.is_none());
    assert_eq!(preview["op"]["put"]["item"]["text"], "Fixture formal ");
    drop(events);
    call.finish("reply");
    let run_cursor = json!(run_cursor.expect("a committed update carries a cursor"));

    let terminal = engine.wait_fact(session, "run.ended").await;
    assert_eq!(terminal["outcome"], "completed");
    let mut resumed = engine.subscribe(session, &run_cursor).await;
    assert!(resumed.until(|event, _| event == "live_snapshot").await.0.is_none());
    let (terminal_cursor, update) = resumed.until(|event, data| {
        event == "update" && data["snapshot"]["activity"] == "idle"
    }).await;
    let terminal_cursor = terminal_cursor.expect("the terminal update carries its committed cursor");
    let terminal_items = update["upsert_items"].as_array().unwrap();
    assert!(terminal_items.iter().any(|item| {
        item["kind"] == "run" && item["run_id"] == run_id && item["outcome"] == "completed"
            && item["item_id"] == started_card["item_id"]
            && item["seq"] == started_card["seq"] && item["idx"] == started_card["idx"]
            && item["rev"].as_i64().unwrap() > started_card["rev"].as_i64().unwrap()
    }));
    assert!(terminal_items.iter().any(|item| {
        item["kind"] == "assistant_message" && item["text"] == "Fixture formal reply"
            && item["replaces"].as_array().is_some_and(|ids| ids.contains(&preview["op"]["put"]["item"]["item_id"]))
    }));
    drop(resumed);
    let db = engine.database();
    let counts = db.query_row(
        "SELECT (SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.started'),
                (SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.ended'),
                (SELECT count(*) FROM lease WHERE session_id = ?1),
                (SELECT count(*) FROM view_timeline WHERE session_id = ?1 AND instr(payload, 'Fixture formal reply') > 0)",
        [session], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?)),
    ).unwrap();
    assert_eq!(counts, (1, 1, 0, 1));
    assert_eq!(engine.count("SELECT count(*) FROM view_agent WHERE session_id = ?1 AND status = 'idle' AND config_request_id = 'input-1'", [session]), 1);
    let page = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let agent = &page["snapshot"]["agents"][0];
    assert_eq!(agent["config_request_id"], "input-1");
    assert_eq!(agent["model"], json!({
        "id":"fixture-catalog", "name":"fixture-wire-model",
        "provider":"openai-responses", "thinking_level":"medium"
    }));
    assert_eq!(page["snapshot"]["activity"], "idle");
    assert_eq!(agent["last_completed"]["run_id"], run_id);
    // The fixture streams a reply without reporting usage. Preserve its timing,
    // and leave speed and counts unknown in both the update and reopened page.
    assert!(agent["last_call"]["first_token_ms"].is_number());
    assert!(agent["last_call"]["tokens_per_s"].is_null());
    assert!(agent["last_call"]["completion_tokens"].is_null());
    assert_eq!(page["snapshot"]["agents"][0], json!({
        "agent_id":"m", "rev":agent["rev"], "status":"idle", "suspended":false, "model_id":"fixture-catalog",
        "stage":null, "tool_sources":agent["tool_sources"], "inherited_subagents":[],
        "thinking_level":"medium", "config_request_id":"input-1", "context_usage":agent["context_usage"],
        "last_call":agent["last_call"],
        "last_title":"Fixture first message",
        "last_outcome":"completed",
        "model":agent["model"], "permission":agent["permission"], "last_completed":agent["last_completed"]
    }));
    assert_ne!(page["observation_cursor"], first_page["observation_cursor"]);
    assert_eq!(page["observation_cursor"], terminal_cursor);
    assert_eq!(page["snapshot"], update["snapshot"]);
    assert!(page["snapshot"]["rev"].as_i64().is_some_and(|rev| rev > 1));
    let items = page["items"].as_array().unwrap();
    assert!(terminal_items.iter().all(|item| items.contains(item)));
    assert_eq!(items.iter().filter(|item| item["kind"] == "run" && item["outcome"] == "completed").count(), 1);
    assert!(items.iter().any(|item| item["kind"] == "assistant_message" && item["text"] == "Fixture formal reply"));
    assert!(items.iter().any(|item| item["kind"] == "input.rejected" && item["request_id"] == "bad-model-reference"));

    // The first input is already in the journal. Its request ID can name a
    // new queued input and a distinct Run once it is out of the mailbox.
    engine.hold_input(session);
    assert_eq!(engine.post_ok(path, submission).await, receipt);
    let requeued = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let requeued_inputs = requeued["snapshot"]["queued_inputs"].as_array().unwrap();
    assert_eq!(requeued["snapshot"]["activity"], "idle");
    assert_eq!(requeued_inputs.len(), 1);
    assert_eq!(requeued_inputs[0]["request_id"], "input-1");
    assert_ne!(requeued_inputs[0]["arrival"], queued_inputs[0]["arrival"]);
    engine.release_input(session);
    let second_call = engine.model.next_of("fixture-wire-model").await;
    let second_running = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let second_run = second_running["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    assert_ne!(second_run, run_id);
    second_call.finish("Fixture second reply");
    engine.eventually("the second Run to commit its own terminal fact", |db| {
        let ended: bool = db.query_row(
            "SELECT EXISTS (SELECT 1 FROM journal WHERE session_id = ?1 AND run_id = ?2 AND type = 'run.ended')",
            [session, second_run], |row| row.get(0),
        ).unwrap();
        ended.then_some(())
    }).await;

    let first_run = items.iter().find(|item| item["kind"] == "run" && item["run_id"] == run_id).unwrap();
    let checkpoint = first_run["rewind_checkpoint_id"].as_str().unwrap();
    let rewind = engine.post_ok("/sessions/rewind", json!({
        "session_id":session, "request_id":"rewind-first-message", "checkpoint_id":checkpoint
    })).await;
    assert_eq!(rewind, json!({
        "session_id":session, "request_id":"rewind-first-message", "status":"rewound",
    }));
    let mut stale = engine.subscribe(session, &page["observation_cursor"]).await;
    let (id, reset) = stale.until(|event, _| event == "reset").await;
    assert!(id.is_none());
    assert_eq!(reset, json!({"reason":"history_changed"}));
    assert!(stale.response.chunk().await.unwrap().is_none());
    let rebuilt = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    assert_ne!(rebuilt["observation_cursor"], page["observation_cursor"]);
    assert!(!rebuilt["items"].as_array().unwrap().iter().any(|item| item["run_id"] == run_id));
    let mut fresh = engine.subscribe(session, &rebuilt["observation_cursor"]).await;
    assert!(fresh.until(|event, _| event == "live_snapshot").await.0.is_none());
    drop(fresh);

    engine.post_ok("/sessions/archive", json!({"session_id":session,"request_id":"archive-timeline"})).await;
    engine.post_ok("/sessions/restore", json!({"session_id":session,"request_id":"restore-timeline"})).await;
    let mut before_restore = engine.subscribe(session, &rebuilt["observation_cursor"]).await;
    let (id, reset) = before_restore.until(|event, _| event == "reset").await;
    assert!(id.is_none());
    assert_eq!(reset, json!({"reason":"history_changed"}));
    assert!(before_restore.response.chunk().await.unwrap().is_none());
    engine.shutdown().await;
}

#[tokio::test]
async fn session_resume_resets_when_the_committed_interval_exceeds_its_budget() {
    use anywhere_engine_store::store::observe::MAX_TIMELINE_CHANGES;

    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"observation-gap"})).await;
    let session = created["session_id"].as_str().unwrap();
    let opening = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let mut initial_stream = engine.subscribe(session, &opening["observation_cursor"]).await;
    initial_stream.until(|event, _| event == "live_snapshot").await;
    drop(initial_stream);

    let submission = catalog_submission(session, &engine.model.url);
    engine.post_ok("/sessions/inputs/submit", submission).await;
    let call = engine.model.next_of("fixture-wire-model").await;
    call.finish("Reply preserved across reset");
    assert_eq!(engine.wait_fact(session, "run.ended").await["outcome"], "completed");
    let committed = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;

    // Seed an older Run whose committed history exceeds the catch-up budget.
    // The latest Run remains intact and must still be available after the reset.
    let max_changes = i64::try_from(MAX_TIMELINE_CHANGES).unwrap();
    let db = engine.writable_database();
    db.execute(
        "WITH RECURSIVE sequence(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM sequence WHERE n <= ?3)
         INSERT INTO view_timeline (session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, payload, product_id)
         SELECT ?1, ?2, 1, n, CASE WHEN n = 1 THEN 'older-run' ELSE 'fixture-gap:' || n END,
                1, a.rev, 'older-run', CASE WHEN n = 1 THEN 'run' ELSE 'model.call.content' END,
                CASE WHEN n = 1 THEN '{\"outcome\":\"completed\"}' ELSE '{\"content\":\"fixture history\"}' END,
                a.product_id
         FROM sequence JOIN view_agent a ON a.session_id = ?1 AND a.agent_id = ?2",
        rusqlite::params![session, MAIN, max_changes],
    ).unwrap();

    let mut stale = engine.subscribe(session, &opening["observation_cursor"]).await;
    let (id, reset) = stale.until(|event, _| event == "reset").await;
    assert!(id.is_none());
    assert_eq!(reset, json!({"reason":"history_gap"}));
    assert!(stale.response.chunk().await.unwrap().is_none());

    let rebuilt = engine.post_ok("/sessions/timeline/read", json!({"session_id":session,"limit":1})).await;
    assert_eq!(rebuilt["snapshot"], committed["snapshot"]);
    assert_eq!(rebuilt["observation_cursor"], committed["observation_cursor"]);
    let items = rebuilt["items"].as_array().unwrap();
    assert!(items.ends_with(committed["items"].as_array().unwrap()));
    assert!(items.iter().any(|item| item["kind"] == "assistant_message" && item["text"] == "Reply preserved across reset"));
    assert!(rebuilt["before"].is_string());
    let older = engine.post_ok("/sessions/timeline/read", json!({"session_id":session,"before":rebuilt["before"]})).await;
    assert!(older["items"].as_array().unwrap().iter().any(|item| item["kind"] == "run" && item["run_id"] == "older-run"));
    let mut fresh = engine.subscribe(session, &rebuilt["observation_cursor"]).await;
    assert!(fresh.until(|event, _| event == "live_snapshot").await.0.is_none());
    drop(fresh);
    engine.shutdown().await;
}

#[tokio::test]
async fn session_creation_round_trips_exported_background() {
    let engine = Engine::start().await;
    let source = engine.post_ok("/sessions/create", json!({
        "request_id": "background-source",
        "background_messages": [
            {"role":"summary-info", "content":"Earlier work"},
            {"role":"user", "content":"Read attached notes", "attachments":[
                {"device_id":"source-device", "path":"/work/notes.txt"}
            ]},
            {"role":"assistant", "content":"", "tool_calls":[
                {"id":"read-1", "name":"Read", "arguments":{"path":"notes.txt"}}
            ]},
            {"role":"tool", "tool_call_id":"read-1", "tool_name":"Read",
             "outcome":"invalid_params", "is_error":true, "content":"Read failed",
             "attachments":[{"device_id":"source-device", "path":"/work/read-log.txt"}],
             "system_reminders":[{"role":"system-reminder", "kind":"tool_result_offloaded",
                "content":"Full result on Device",
                "payload":{"device_id":"source-device", "path":"/work/full-result.txt", "size":100}}]},
            {"role":"system-reminder", "kind":"fixture_fact", "content":"Notes are read-only"},
        ]
    })).await;
    let exported = engine.post_ok("/v1/sessions/context", json!({
        "session_id":source["session_id"], "agent_id":"m",
    })).await["background_messages"].clone();
    assert_eq!(exported[1]["attachments"][0]["device_id"], "source-device");
    assert_eq!(exported[3]["outcome"], "invalid_params");
    assert_eq!(exported[3]["attachments"][0]["path"], "/work/read-log.txt");
    assert_eq!(exported[3]["system_reminders"][0]["payload"]["path"], "/work/full-result.txt");
    assert_eq!(exported[4]["kind"], "fixture_fact");
    assert_eq!(exported[5]["kind"], "injection_footer");

    let request = json!({"request_id":"background-round-trip","background_messages":exported});
    let created = engine.post_ok("/sessions/create", request.clone()).await;
    let target = created["session_id"].as_str().unwrap();
    assert_ne!(created["session_id"], source["session_id"]);
    assert_eq!(engine.post_ok("/sessions/create", request.clone()).await, created);
    let imported = engine.post_ok("/v1/sessions/context", json!({
        "session_id":target, "agent_id":"m",
    })).await;
    assert_eq!(imported["background_messages"], exported);
    let view = engine.post_ok("/sessions/timeline/read", json!({"session_id":target})).await;
    assert_eq!(view["snapshot"]["activity"], "idle");
    assert_eq!(view["items"], json!([]));
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [target]), 0);
    assert_eq!(engine.count("SELECT count(*) FROM lease WHERE session_id = ?1", [target]), 0);

    let before = engine.snapshot();
    let mut altered = request.clone();
    altered["background_messages"][4]["content"] = json!("Different fact");
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), "/sessions/create", altered).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"]["code"], "REQUEST_CONFLICT");
    let mut incomplete = request;
    incomplete["request_id"] = json!("unclosed-exported-background");
    incomplete["background_messages"].as_array_mut().unwrap().remove(3);
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), "/sessions/create", incomplete).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "INVALID_BACKGROUND");
    assert_eq!(error["error"]["details"]["reason"], "unclosed_tool_calls");
    assert_eq!(error["error"]["details"]["path"], "/background_messages/2/tool_calls");
    assert_eq!(error["error"]["details"]["missing_tool_call_ids"], json!(["read-1"]));

    let mut invalid_result = exported;
    invalid_result[3]["outcome"] = json!("running");
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), "/sessions/create", json!({
        "request_id":"nonterminal-exported-background", "background_messages":invalid_result,
    })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "INVALID_BACKGROUND");
    assert_eq!(error["error"]["details"]["path"], "/background_messages/3");
    assert_eq!(engine.snapshot(), before);
    engine.shutdown().await;
}

#[tokio::test]
async fn creation_receipts_are_stable_and_scoped_to_the_authenticated_product() {
    let engine = Engine::start().await;
    let path = "/sessions/create";
    let request_id = "create-replay";
    let request = json!({
        "request_id": request_id,
        "background_messages": [{"role":"user", "content":"fixture background"}]
    });
    let first = engine.post_ok(path, request.clone()).await;
    let session = first["session_id"].as_str().unwrap();
    assert_eq!(first, json!({
        "request_id": request_id, "session_id": session, "main_agent_id": "m", "status": "created"
    }));
    let mut retry = request.clone();
    retry["main_agent_id"] = json!("m");
    assert_eq!(engine.post_ok(path, retry).await, first);

    let mut batch = json!({
        "request_id": "reordered-tools",
        "background_messages": [
            {"role":"assistant", "content":"", "tool_calls":[
                {"id":"a", "name":"Read", "arguments":{}},
                {"id":"b", "name":"Read", "arguments":{}}
            ]},
            {"role":"tool", "tool_call_id":"b", "tool_name":"Read", "outcome":"failed", "is_error":true, "content":"missing"},
            {"role":"tool", "tool_call_id":"a", "tool_name":"Read", "outcome":"completed", "content":"found"}
        ]
    });
    let batch_receipt = engine.post_ok(path, batch.clone()).await;
    batch["background_messages"].as_array_mut().unwrap().swap(1, 2);
    assert_eq!(engine.post_ok(path, batch).await, batch_receipt);

    let stored = engine.snapshot();
    let mut different = request.clone();
    different["metadata"] = json!({});
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), path, different).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"]["code"], "REQUEST_CONFLICT");
    assert_eq!(engine.snapshot(), stored);

    let mut forged = request.clone();
    forged["product_code"] = json!(PRODUCT_A);
    let (status, error) = engine.post_as(&engine.token(PRODUCT_B), path, forged).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "INVALID_ARGUMENT");
    assert_eq!(engine.snapshot(), stored);

    let incomplete = json!({
        "request_id": "unclosed-background",
        "background_messages": [{
            "role": "assistant", "content": "",
            "tool_calls": [{"id": "read-1", "name": "Read", "arguments": {}}]
        }],
    });
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), path, incomplete).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "INVALID_BACKGROUND");
    assert_eq!(error["error"]["details"]["reason"], "unclosed_tool_calls");
    assert_eq!(error["error"]["details"]["path"], "/background_messages/0/tool_calls");
    assert_eq!(engine.snapshot(), stored);

    let (status, other) = engine.post_as(&engine.token(PRODUCT_B), path, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(other["session_id"], first["session_id"]);
    assert_eq!(engine.count("SELECT count(*) FROM view_agent WHERE status = 'idle'", []), 3);
    assert_eq!(engine.count("SELECT count(*) FROM view_context", []), 5);
    assert_eq!(engine.count("SELECT count(*) FROM inbox", []), 0);
    assert_eq!(engine.count("SELECT count(*) FROM lease", []), 0);
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE type = 'run.started'", []), 0);
}

#[tokio::test]
async fn cross_product_mutations_are_rejected_without_facts_and_same_product_controls_succeed() {
    let mut engine = Engine::start().await;
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"create-main"}))
        .await;
    assert_eq!(created["status"], "created");
    let session = created["session_id"].as_str().unwrap().to_owned();
    assert_eq!(engine.count(
        "SELECT count(*) FROM view_agent WHERE session_id = ?1 AND product_id = ?2",
        [&session, PRODUCT_A],
    ), 1, "SK-09: the authenticated product owns the created session");
    let model_url = engine.model.url.clone();

    for (path, outcome) in [("/v1/sessions/approve", "approved"), ("/v1/sessions/resolve", "resolved")] {
        let (status, body) = engine.post_as(&engine.token(PRODUCT_A), path, json!({
            "session_id":session, "agent_id":MAIN, "block_id":"b-retired", "outcome":outcome,
        })).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(body["error"], "NOT_FOUND");
    }

    // The engine refuses a `caller` claim outright: the wire contract carries
    // no caller field, identity comes from the JWT alone (SK-09).
    let (status, refused) = engine
        .post_b("/sessions/create", json!({"request_id":"forged-create","caller":FORGED_CALLER}), false)
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refused["error"]["code"], "INVALID_ARGUMENT");
    assert_ne!(
        refused.get("session_id").and_then(Value::as_str),
        Some(session.as_str()),
        "a forged caller must never resolve to product A's session"
    );

    // ---- withdraw + stop: a Run held in flight keeps a fresh message pending.
    engine
        .submit_message(
            &session,
            "start-r1",
            json!({
                "agent":{"name":MAIN,"model_policy":{"model_id":"cross-main"}},
                "models":[model(&model_url, "cross-main")],
                "permission":{"preset":"workspace_default"},
            }),
        )
        .await;
    let hang = engine.model.next_of("cross-main").await;
    engine.held.push(hang); // never answered: Run 1 stays in flight
    engine.wait_status(&session, "running").await;
    let receipt = engine.post_ok("/sessions/inputs/submit", json!({
        "session_id": &session,
        "request_id": "withdraw-case",
        "input": {"kind":"message", "text":"Fixture task withdraw-case"},
    })).await;
    assert_eq!(receipt, json!({"request_id":"withdraw-case", "status":"accepted"}));
    engine.quiesce(&session).await;
    let pending_count = || engine.count(
        "SELECT COUNT(*) FROM inbox WHERE session_id = ?1 AND request_id = 'withdraw-case'",
        [&session],
    );
    assert_eq!(pending_count(), 1, "a busy agent leaves the input pending");

    let before = engine.snapshot();
    let withdrawal = json!({"session_id":&session, "input_request_id":"withdraw-case"});
    for (forged, code) in [(false, "SESSION_NOT_FOUND"), (true, "INVALID_ARGUMENT")] {
        let (status, body) = engine.post_b("/sessions/inputs/withdraw", withdrawal.clone(), forged).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], code);
    }
    assert_eq!(engine.snapshot(), before, "cross-product withdrawal writes no facts");
    let timeline = engine.post_ok("/sessions/timeline/read", json!({"session_id":&session})).await;
    let run_id = timeline["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    let stop = json!({"session_id":&session,"run_id":run_id});
    for (forged, code) in [(false, "SESSION_NOT_FOUND"), (true, "INVALID_ARGUMENT")] {
        let (status, body) = engine.post_b("/sessions/stop", stop.clone(), forged).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], code);
    }
    assert_eq!(engine.snapshot(), before, "cross-product stop writes no facts");

    // Same-product control: withdraw lands its fact (the pending inbox row is
    // gone), and stop closes the held Run with an interrupted ending.
    let withdrawn = engine.post_ok("/sessions/inputs/withdraw", withdrawal).await;
    assert_eq!(withdrawn, json!({"input_request_id":"withdraw-case", "status":"withdrawn"}));
    assert_eq!(pending_count(), 0, "withdraw removes the pending inbox row");
    let accepted = engine.post_ok("/sessions/stop", stop).await;
    assert_eq!(accepted, json!({"status":"accepted","run_id":run_id}));
    let ended = engine.wait_fact(&session, "run.ended").await;
    assert_eq!(ended["outcome"], "interrupted", "stop writes the interrupted ending");
    engine.wait_status(&session, "idle").await;
    engine.quiesce(&session).await;

    let path = "/sessions/blocks/respond";
    let response = json!({
        "session_id":&session,"block_id":"b-cross-fixture",
        "response":{"kind":"tool_result","outcome":"resolved","content":"fixture answer"},
    });
    let before = engine.snapshot();
    let (status, foreign) = engine.post_b(path, response.clone(), false).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(foreign["error"]["code"], "SESSION_NOT_FOUND");
    let (status, forged) = engine.post_b(path, response.clone(), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(forged["error"]["code"], "INVALID_ARGUMENT");
    let (status, unknown) = engine.post_as(&engine.token(PRODUCT_A), path, response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(unknown["error"]["code"], "BLOCK_NOT_FOUND");
    assert_eq!(engine.snapshot(), before);
    engine.quiesce(&session).await;

    // ---- approve: a Bash call gated by an ask rule parks on an approval block.
    let marker = engine.workspace.join("approve-marker");
    let (attitude, write_roots, command) = if cfg!(windows) {
        // Windows PowerShell 5.1 starts inside the write sandbox only when
        // the Device's private temporary directory is explicitly authorized.
        ("cautious", vec!["{workspace}", "{tmp}"],
            "Set-Content -LiteralPath approve-marker -Value approved -ErrorAction Stop")
    } else {
        ("proceed", vec!["{workspace}"], "printf approved > approve-marker")
    };
    engine
        .submit_message(
            &session,
            "approve-case",
            json!({
                "agent":{"name":MAIN,"model_policy":{"model_id":"cross-main"},"tools":["Bash"]},
                "models":[model(&model_url, "cross-main")],
                "devices":{"list":[{"id":"host-ref","type":"local","root":engine.workspace}]},
                "workspaces":{"active":"current","list":[
                    {"id":"current","path":engine.workspace,"device":"host-ref"}]},
                "permission":{"presence":"attended","attitude":attitude,"description":"Fixture sandbox",
                    "paths":{"write":{"allow":write_roots}},
                    "rules":[{"tools":"Bash","agents":"*",
                        "match":{"command_contains":"approve-marker"},
                        "decision":"ask","reason":"Fixture approval"}]},
            }),
        )
        .await;
    let park = engine.model.next_of("cross-main").await;
    park.tool(
        "approve-fixture",
        "Bash",
        &json!({"command":command}),
    );
    let approval = engine.wait_fact(&session, "approval.started").await;
    let approval_block = approval["block_id"].as_str().unwrap().to_owned();
    engine.quiesce(&session).await;
    let response = json!({"session_id":&session,"block_id":&approval_block,
                         "response":{"kind":"approval","decision":"approved"}});
    let before = engine.snapshot();
    let (status, missing) = engine.post_as(&engine.token(PRODUCT_B), path, response.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(missing["error"]["code"], "SESSION_NOT_FOUND");
    let (status, forged) = engine.post_b(path, response.clone(), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(forged["error"]["code"], "INVALID_ARGUMENT");
    assert_eq!(engine.snapshot(), before);
    let token = engine.token(PRODUCT_A);
    let (first, second) = tokio::join!(
        engine.post_as(&token, path, response.clone()),
        engine.post_as(&token, path, response),
    );
    let (recorded, late) = if first.0 == StatusCode::OK { (first, second) } else { (second, first) };
    assert_eq!(recorded, (StatusCode::OK, json!({"status":"recorded", "block_id":approval_block})));
    assert_eq!(late.0, StatusCode::BAD_REQUEST);
    assert_eq!(late.1["error"]["code"], "BLOCK_NOT_FOUND");
    let ended = engine.wait_fact(&session, "approval.ended").await;
    assert_eq!(ended["outcome"], "approved");
    while let Ok(follow) = timeout(Duration::from_secs(3), engine.model.next_of("cross-main")).await {
        follow.finish("approval answered and run finished");
    }
    engine.wait_status(&session, "idle").await;
    engine
        .eventually("approved marker written by the Device", |_| {
            marker.is_file().then_some(())
        })
        .await;

    // ---- subagent stop: dispatch one child, then stop it as the owner.
    let definitions = json!([{
        "name":"explore","description":"Fixture explorer",
        "model_policy":{"model_id":"cross-child"},
    }]);
    engine
        .submit_message(
            &session,
            "dispatch-case",
            json!({
                "agent":{"name":MAIN,"model_policy":{"model_id":"cross-main"},"tools":["DispatchSubagent"]},
                "models":[model(&model_url, "cross-main"),model(&model_url, "cross-child")],
                "subagents":definitions,
                "permission":{"preset":"workspace_default","name":"Fixture parent"},
                "workspaces":{"active":"current","list":[
                    {"id":"current","path":engine.workspace,"device":"host-ref"}]},
                "devices":{"list":[{"id":"host-ref","type":"local","root":engine.workspace}]},
            }),
        )
        .await;
    let park = engine.model.next_of("cross-main").await;
    park.tool(
        "dispatch-fixture",
        "DispatchSubagent",
        &json!({"template":"explore","task_title":"Fixture dispatch","task":"Report the fixture result"}),
    );
    // The parent continues at the ordinary boundary carrying the dispatch
    // result, and the child starts its own Run; the two turns race, so both
    // selectors park whichever arrives first.
    let parent_boundary = engine.model.next_of("cross-main").await;
    parent_boundary.finish("dispatch accepted at the boundary");
    let child_turn = engine.model.next_of("cross-child").await;
    child_turn.finish("child finished the fixture task");
    let child = engine
        .eventually("created child agent", |db| {
            db.query_row(
                "SELECT agent_id FROM view_agent WHERE session_id = ?1
                 AND parent_agent_id = ?2 AND creation_state = 'created'",
                [&session, MAIN],
                |row| row.get::<_, String>(0),
            )
            .ok()
        })
        .await;
    // The child result wakes the parent once more; answer it to go idle.
    let collected = engine.model.next_of("cross-main").await;
    collected.finish("parent collected the child result");
    engine.wait_status(&session, "idle").await;
    engine.drain_deliveries(&session).await;
    engine.quiesce(&session).await;
    assert_rejected(
        &engine,
        "/v1/sessions/subagents/stop",
        json!({"session_id":&session,"agent_id":&child}),
        "FORBIDDEN",
        "stop_subagent",
    ).await;
    let stopping = engine
        .post_ok(
            "/v1/sessions/subagents/stop",
            json!({"session_id":&session,"agent_id":&child}),
        )
        .await;
    assert_eq!(stopping["status"], "stopping");
    assert_eq!(stopping["agent_id"], child);
    engine.drain_deliveries(&session).await;
    engine.quiesce(&session).await;

    // ---- rewind: two completed runs; B may not rewind, A rewinds to the
    // boundary before the second run.
    for request in ["rewind-1", "rewind-2"] {
        engine
            .submit_message(
                &session,
                request,
                json!({
                    "agent":{"name":MAIN,"model_policy":{"model_id":"cross-main"}},
                    "models":[model(&model_url, "cross-main")],
                    "permission":{"preset":"workspace_default"},
                }),
            )
            .await;
        let turn = engine.model.next_of("cross-main").await;
        turn.finish(&format!("{request} finished"));
    }
    engine.wait_status(&session, "idle").await;
    engine.quiesce(&session).await;
    let ended_seqs = engine.seqs(
        "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2
         AND type = 'run.ended' ORDER BY seq",
        [&session, MAIN],
    );
    assert!(ended_seqs.len() >= 2, "two completed runs before the rewind");
    let boundary = ended_seqs[ended_seqs.len() - 2];
    let timeline = engine.post_ok("/sessions/timeline/read", json!({"session_id":&session})).await;
    let items = timeline["items"].as_array().unwrap();
    let second_input = items.iter().find(|item| item["kind"] == "input" && item["request_id"] == "rewind-2").unwrap();
    let second_run = items.iter().find(|item| item["kind"] == "run" && item["run_id"] == second_input["run_id"]).unwrap();
    let checkpoint = second_run["rewind_checkpoint_id"].as_str().unwrap();
    let before = engine.snapshot();
    let rewind = json!({"session_id":&session,"request_id":"rewind-cross","checkpoint_id":checkpoint});
    for (forged, code) in [(false, "SESSION_NOT_FOUND"), (true, "INVALID_ARGUMENT")] {
        let (status, body) = engine.post_b("/sessions/rewind", rewind.clone(), forged).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], code);
    }
    assert_eq!(engine.snapshot(), before, "cross-product rewind writes no facts");
    let rewound = engine
        .post_ok(
            "/sessions/rewind",
            json!({"session_id":&session,"request_id":"rewind-owner","checkpoint_id":checkpoint}),
        )
        .await;
    assert_eq!(rewound, json!({"session_id":&session,"request_id":"rewind-owner","status":"rewound"}));
    let rewound_fact = engine.wait_fact(&session, "session.rewound").await;
    assert_eq!(rewound_fact["to_seq"], boundary);
    assert_eq!(rewound_fact["checkpoint_id"], checkpoint);
    // The rewind keeps the journal rows and rebuilds the agent's view at the
    // boundary: the timeline reset revision records the rebuilt projection.
    let resets: i64 = engine.count(
        "SELECT timeline_reset_rev FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
        [&session, MAIN],
    );
    assert!(resets > 0, "rewind rebuilds the agent view at the boundary");
    engine.quiesce(&session).await;

    // ---- archive / restore: foreign products see the session as not found.
    let archive = json!({"session_id":&session,"request_id":"archive-owner"});
    let before_archive = engine.snapshot();
    for (forged, code) in [(false, "SESSION_NOT_FOUND"), (true, "INVALID_ARGUMENT")] {
        let (status, body) = engine.post_b("/sessions/archive", archive.clone(), forged).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], code);
    }
    assert_eq!(engine.snapshot(), before_archive, "cross-product archive writes no facts");
    let archived = engine
        .post_ok("/sessions/archive", archive)
        .await;
    assert_eq!(archived["status"], "archived");
    let blocks: i64 = engine.count(
        "SELECT COUNT(*) FROM archive_block WHERE session_id = ?1",
        [&session],
    );
    assert!(blocks >= 1, "archive packs the agents into archive blocks");
    let restore = json!({"session_id":&session,"request_id":"restore-owner"});
    let before_restore = engine.snapshot();
    for (forged, code) in [(false, "SESSION_NOT_FOUND"), (true, "INVALID_ARGUMENT")] {
        let (status, body) = engine.post_b("/sessions/restore", restore.clone(), forged).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], code);
    }
    assert_eq!(engine.snapshot(), before_restore, "cross-product restore writes no facts");
    let restored = engine.post_ok("/sessions/restore", restore).await;
    assert_eq!(restored, json!({"session_id":&session,"request_id":"restore-owner","status":"restored"}));
    let blocks: i64 = engine.count(
        "SELECT COUNT(*) FROM archive_block WHERE session_id = ?1",
        [&session],
    );
    assert_eq!(blocks, 0, "restore rebuilds the hot session");

    // ---- abandon: a registered background process row, removed by its owner.
    engine.writable_database().execute(
        "INSERT INTO background_process (session_id, agent_id, process_id, call_id,
             device_id, stable_device_id, runtime_instance_id, workspace_id, note, registered_at, product_id)
         VALUES (?1, ?2, 'fixture-process', 'fixture-call', 'host-ref', NULL, NULL, NULL,
             'cross product fixture', ?3, ?4)",
        rusqlite::params![
            session,
            MAIN,
            SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs_f64(),
            PRODUCT_A,
        ],
    )
    .unwrap();
    engine.quiesce(&session).await;
    assert_rejected(
        &engine,
        "/v1/sessions/processes/abandon",
        json!({"session_id":&session,"processes":[{"agent_id":MAIN,"process_id":"fixture-process"}]}),
        "AGENT_NOT_FOUND",
        "abandon",
    ).await;
    let abandoned = engine
        .post_ok(
            "/v1/sessions/processes/abandon",
            json!({"session_id":&session,"processes":[{"agent_id":MAIN,"process_id":"fixture-process"}]}),
        )
        .await;
    assert_eq!(abandoned["status"], "abandoned");
    let left: i64 = engine.count(
        "SELECT COUNT(*) FROM background_process WHERE session_id = ?1",
        [&session],
    );
    assert_eq!(left, 0, "abandon removes the registration row");

    engine.shutdown().await;
}

// @scenario withdraw-pending-session-input@43b81ffc96284366
#[tokio::test]
async fn pending_input_withdrawal_is_scoped_to_the_product_and_serialized_with_read_in() {
    const SUBMIT: &str = "/sessions/inputs/submit";
    const WITHDRAW: &str = "/sessions/inputs/withdraw";
    const AGENT: &str = "custom-main";
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"withdraw-session", "main_agent_id":AGENT})).await;
    let session = created["session_id"].as_str().unwrap();
    engine.hold_input_of(session, AGENT);
    let input = catalog_submission(session, &engine.model.url);
    let withdrawal = json!({"session_id":session, "input_request_id":"input-1"});
    let durable = |engine: &Engine| {
        let key = [session, AGENT];
        (
            engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2", key),
            engine.count("SELECT rev FROM view_agent WHERE session_id = ?1 AND agent_id = ?2", key),
            engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND agent_id = ?2", key),
        )
    };

    engine.post_ok(SUBMIT, input.clone()).await;
    let before = durable(&engine);
    assert_eq!((before.0, before.2), (1, 1));
    let (status, rejected) = engine.post_as(&engine.token(PRODUCT_B), WITHDRAW, withdrawal.clone()).await;
    assert_eq!((status, rejected["error"]["code"].as_str()), (StatusCode::BAD_REQUEST, Some("SESSION_NOT_FOUND")));
    assert_eq!(durable(&engine), before);

    let mut invalid = withdrawal.clone();
    invalid["agent_id"] = json!(AGENT);
    let (status, rejected) = engine.post_as(&engine.token(PRODUCT_A), WITHDRAW, invalid).await;
    assert_eq!((status, rejected["error"]["code"].as_str()), (StatusCode::BAD_REQUEST, Some("INVALID_ARGUMENT")));
    assert_eq!(durable(&engine), before);

    let read = json!({"session_id":session});
    let opening = engine.post_ok("/sessions/timeline/read", read.clone()).await;
    assert_eq!(opening["snapshot"]["queued_inputs"][0]["request_id"], "input-1");
    let arrival = opening["snapshot"]["queued_inputs"][0]["arrival"].as_i64().unwrap();
    let mut stream = engine.subscribe(session, &opening["observation_cursor"]).await;
    let (preview_id, _) = stream.until(|event, _| event == "live_snapshot").await;
    assert!(preview_id.is_none());

    assert_eq!(engine.post_ok(WITHDRAW, withdrawal.clone()).await,
        json!({"input_request_id":"input-1", "status":"withdrawn"}));
    let removed = (0, before.1 + 1, before.2);
    assert_eq!(durable(&engine), removed);
    let (id, update) = stream.until(|event, data| {
        event == "update" && data["snapshot"]["queued_inputs"] == json!([])
    }).await;
    // An update may omit unchanged timeline items. A recovered update may
    // include the empty array instead.
    if let Some(items) = update.get("upsert_items") {
        assert_eq!(items, &json!([]));
    }
    let current = engine.post_ok("/sessions/timeline/read", read.clone()).await;
    assert_eq!(current["observation_cursor"], id.expect("withdrawal has a committed cursor"));
    assert_ne!(current["observation_cursor"], opening["observation_cursor"]);
    assert_eq!(current["snapshot"], update["snapshot"]);
    assert_eq!(current["items"], opening["items"]);
    drop(stream);

    let (status, absent) = engine.post_as(&engine.token(PRODUCT_A), WITHDRAW, withdrawal.clone()).await;
    assert_eq!((status, absent["error"]["code"].as_str()), (StatusCode::BAD_REQUEST, Some("INPUT_NOT_FOUND")));
    assert_eq!(durable(&engine), removed);
    assert_eq!(engine.post_ok("/sessions/timeline/read", read.clone()).await["observation_cursor"], current["observation_cursor"]);

    // A delayed card action still addresses the previous inbox row.
    engine.post_ok(SUBMIT, input.clone()).await;
    let queued = engine.post_ok("/sessions/timeline/read", read.clone()).await;
    let new_arrival = queued["snapshot"]["queued_inputs"][0]["arrival"].as_i64().unwrap();
    assert_ne!(new_arrival, arrival);
    let before_retry = durable(&engine);
    let mut selected = withdrawal.clone();
    selected["expected_arrival"] = json!(arrival);
    let (status, absent) = engine.post_as(&engine.token(PRODUCT_A), WITHDRAW, selected.clone()).await;
    assert_eq!((status, absent["error"]["code"].as_str()), (StatusCode::BAD_REQUEST, Some("INPUT_NOT_FOUND")));
    assert_eq!(durable(&engine), before_retry);
    let after_retry = engine.post_ok("/sessions/timeline/read", read).await;
    assert_eq!(after_retry["observation_cursor"], queued["observation_cursor"]);
    assert_eq!(after_retry["snapshot"]["queued_inputs"], queued["snapshot"]["queued_inputs"]);

    for invalid_arrival in [json!(null), json!(0), json!(-1), json!(1.5), json!(1_u64 << 53)] {
        selected["expected_arrival"] = invalid_arrival;
        let (status, rejected) = engine.post_as(&engine.token(PRODUCT_A), WITHDRAW, selected.clone()).await;
        assert_eq!((status, rejected["error"]["code"].as_str()), (StatusCode::BAD_REQUEST, Some("INVALID_ARGUMENT")));
    }
    assert_eq!(durable(&engine), before_retry);

    selected["expected_arrival"] = json!(new_arrival);
    assert_eq!(engine.post_ok(WITHDRAW, selected).await,
        json!({"input_request_id":"input-1", "status":"withdrawn"}));
    assert_eq!(durable(&engine), (0, before_retry.1 + 1, before_retry.2));

    engine.post_ok(SUBMIT, input).await;
    assert_eq!(engine.release_input_of(session, AGENT), 1);
    let call = engine.model.next_of("fixture-wire-model").await;
    let read_in = durable(&engine);
    assert_eq!(read_in.0, 0);
    let (status, absent) = engine.post_as(&engine.token(PRODUCT_A), WITHDRAW, withdrawal).await;
    assert_eq!((status, absent["error"]["code"].as_str()), (StatusCode::BAD_REQUEST, Some("INPUT_NOT_FOUND")));
    assert_eq!(durable(&engine), read_in);
    call.finish("finished");
    engine.eventually("the custom main agent to finish its Run", |db| {
        db.query_row(
            "SELECT 1 FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'run.ended'",
            [session, AGENT],
            |_| Ok(()),
        ).ok()
    }).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn withdrawal_distinguishes_owned_archives_from_inaccessible_sessions() {
    const WITHDRAW: &str = "/sessions/inputs/withdraw";
    let engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"withdraw-archive"})).await;
    let session = created["session_id"].as_str().unwrap();
    let request = json!({"session_id":session, "input_request_id":"input-1"});
    engine.post_ok("/sessions/archive", json!({"session_id":session,"request_id":"archive-withdrawal"})).await;
    assert_eq!(engine.count("SELECT count(*) FROM view_agent WHERE session_id = ?1", [session]), 0);

    for (product, expected) in [(PRODUCT_A, "SESSION_ARCHIVED"), (PRODUCT_B, "SESSION_NOT_FOUND")] {
        let (status, body) = engine.post_as(&engine.token(product), WITHDRAW, request.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], expected);
    }

    engine.post_ok("/sessions/delete", json!({"session_id":session,"request_id":"delete-withdrawal"})).await;
    let (status, body) = engine.post_as(&engine.token(PRODUCT_A), WITHDRAW, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "SESSION_NOT_FOUND");
    engine.shutdown().await;
}

#[tokio::test]
async fn status_read_reports_idle_then_running_from_the_sessions_own_committed_facts() {
    const PATH: &str = "/sessions/status/read";
    let mut engine = Engine::start().await;
    // A custom main id: the status must echo the created one, never a default.
    let created = engine.post_ok("/sessions/create", json!({"request_id":"status-main", "main_agent_id":"orchestrator"})).await;
    let session = created["session_id"].as_str().unwrap();
    assert_eq!(created["main_agent_id"], "orchestrator");

    // Closing story 1 — idle: a fresh session has no started Run.
    let initial = engine.post_ok("/sessions/timeline/read", json!({"session_id": session})).await;
    assert_eq!(engine.post_ok(PATH, json!({"session_ids":[session, session, "missing-session"]})).await, json!({
        "items": [
            {"session_id": session, "result": "ok", "lifecycle": "active", "activity": "idle",
             "main_agent_id": "orchestrator", "pending_block_count": 0,
             "summary": {"rev": initial["snapshot"]["rev"], "agent_rev": initial["snapshot"]["agents"][0]["rev"],
                 "working": false, "last_completed": null, "last_outcome": null,
                 "last_activity_at": null, "attention": []}},
            {"session_id": "missing-session", "result": "not_found"},
        ]
    }));
    // A queued input does not make the session running.
    engine.hold_input_of(session, "orchestrator");
    let submission = catalog_submission(session, &engine.model.url);
    assert_eq!(engine.post_ok("/sessions/inputs/submit", submission).await,
        json!({"request_id":"input-1", "status":"accepted"}));
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [session]), 1);
    assert_eq!(engine.post_ok(PATH, json!({"session_ids":[session]})).await["items"][0]["activity"], "idle");

    // The model pauses after the engine has committed the start of the Run.
    assert_eq!(engine.release_input_of(session, "orchestrator"), 1);
    let call = engine.model.next_of("fixture-wire-model").await;
    let running = engine.post_ok(PATH, json!({"session_ids":[session]})).await;
    let active = engine.post_ok("/sessions/timeline/read", json!({"session_id": session})).await;
    let started = active["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run").unwrap()["started_at"].as_f64().unwrap();
    assert_eq!(running, json!({"items": [
        {"session_id": session, "result": "ok", "lifecycle": "active", "activity": "running",
         "main_agent_id": "orchestrator", "pending_block_count": 0,
         "summary": {"rev": active["snapshot"]["rev"], "agent_rev": active["snapshot"]["agents"][0]["rev"],
             "working": true, "last_completed": null, "last_outcome": null,
             "last_activity_at": started, "attention": []}}
    ]}));
    // Product isolation: another product's valid JWT sees nothing of it.
    let (status, other) = engine.post_as(&engine.token(PRODUCT_B), PATH, json!({"session_ids":[session]})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(other, json!({"items": [{"session_id": session, "result": "not_found"}]}));

    // The terminal commit closes the story: back to idle on the same facts.
    call.finish("status fixture reply");
    let ended = engine.eventually("orchestrator Run to commit", |db| {
        let content: String = db.query_row(
            "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = 'orchestrator' AND type = 'run.ended'",
            [session], |row| row.get(0),
        ).ok()?;
        Some(serde_json::from_str::<Value>(&content).unwrap())
    }).await;
    assert_eq!(ended["outcome"], "completed");
    let idle = engine.post_ok(PATH, json!({"session_ids":[session]})).await;
    assert_eq!(idle["items"][0]["activity"], "idle");
    assert_eq!(idle["items"][0]["main_agent_id"], "orchestrator");
    assert_eq!(idle["items"][0]["summary"]["working"], false);
    assert_eq!(idle["items"][0]["summary"]["last_outcome"], "completed");

    // The contract closes the request object too: an unknown field is refused
    // before any Store read.
    let (status, _) = engine.post_as(&engine.token(PRODUCT_A), PATH, json!({"session_ids":[session], "extra": true})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    engine.shutdown().await;
}

// @proves AR-02 AR-03 AR-04 AR-05 SK-09
#[tokio::test]
async fn status_read_publishes_archived_lifecycle_and_hides_a_cleared_session() {
    const PATH: &str = "/sessions/status/read";
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"status-archive", "main_agent_id":"archivist"})).await;
    let session = created["session_id"].as_str().unwrap();

    // Archived: still visible, as `ok` + `archived` + `idle` + no pending block,
    // and the main id comes from the marker-bearing block (no hot row is left).
    engine.post_ok("/sessions/archive", json!({"session_id":session,"request_id":"archive-archivist"})).await;
    assert_eq!(engine.count("SELECT count(*) FROM view_agent WHERE session_id = ?1", [session]), 0);
    let marked: i64 = engine.count(
        "SELECT count(*) FROM archive_block WHERE session_id = ?1 AND creation_request_id = 'status-archive' AND payload IS NOT NULL",
        [session],
    );
    assert_eq!(marked, 1, "the main row's block carries the creation request");
    assert_eq!(engine.post_ok(PATH, json!({"session_ids":[session]})).await, json!({"items": [
        {"session_id": session, "result": "ok", "lifecycle": "archived", "activity": "idle",
         "main_agent_id": "archivist", "pending_block_count": 0}
    ]}));
    // Another product cannot see the archived session.
    let (_, other) = engine.post_as(&engine.token(PRODUCT_B), PATH, json!({"session_ids":[session]})).await;
    assert_eq!(other, json!({"items": [{"session_id": session, "result": "not_found"}]}));

    // Restored: active and idle again.
    engine.post_ok("/sessions/restore", json!({"session_id":session,"request_id":"restore-archivist"})).await;
    let restored = engine.post_ok(PATH, json!({"session_ids":[session]})).await;
    assert_eq!(restored["items"][0]["lifecycle"], "active");
    assert_eq!(restored["items"][0]["main_agent_id"], "archivist");

    engine.post_ok("/sessions/archive", json!({"session_id":session,"request_id":"archive-archivist-again"})).await;
    let deleted = engine.post_ok("/sessions/delete", json!({"session_id":session,"request_id":"delete-archivist"})).await;
    assert_eq!(deleted["status"], "deleted");
    assert_eq!(engine.count("SELECT count(*) FROM archive_block WHERE session_id = ?1 AND payload IS NULL", [session]), 1);
    assert_eq!(engine.post_ok(PATH, json!({"session_ids":[session]})).await,
        json!({"items": [{"session_id": session, "result": "not_found"}]}));

    engine.shutdown().await;
}

// @scenario archive-close-active@331eb0ca38137d13
#[tokio::test]
async fn current_archive_lifecycle_reports_running_work_and_queued_inputs() {
    let mut engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"archive-busy"})).await;
    let session = created["session_id"].as_str().unwrap();
    let submit = "/sessions/inputs/submit";
    engine.post_ok(submit, catalog_submission(session, &engine.model.url)).await;
    let model = engine.model.next_of("fixture-wire-model").await;
    engine.post_ok(submit, json!({
        "session_id":session, "request_id":"archive-pending",
        "input":{"kind":"message","text":"This input is still queued"},
    })).await;

    let token = engine.token(PRODUCT_A);
    let path = "/sessions/archive";
    let request = json!({"session_id": session, "request_id": "archive-while-busy"});
    let mut explicit = request.clone();
    explicit["close_active"] = json!(false);
    for check in [request.clone(), explicit.clone()] {
        let (status, body) = engine.post_as(&token, path, check).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], "ARCHIVE_BLOCKED");
        assert_eq!(body["error"]["details"], json!({
            "activity":"running", "pending_block_count":0, "queued_input_count":1,
        }));
    }
    for invalid in [Value::Null, json!("true"), json!(1), json!({})] {
        explicit["close_active"] = invalid;
        let (status, body) = engine.post_as(&token, path, explicit.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], "INVALID_ARGUMENT");
    }
    explicit["close_active"] = json!(true);
    for other_path in ["/sessions/restore", "/sessions/delete"] {
        let (status, body) = engine.post_as(&token, other_path, explicit.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], "INVALID_ARGUMENT");
    }
    let (status, body) = engine.post_as(&engine.token(PRODUCT_B), path, explicit.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "SESSION_NOT_FOUND");
    assert_eq!(engine.count("SELECT count(*) FROM archive_block WHERE session_id = ?1", [session]), 0);
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [session]), 1);

    let receipt = json!({
        "session_id": session, "request_id": "archive-while-busy", "status": "archived",
    });
    assert_eq!(engine.post_ok(path, explicit.clone()).await, receipt);
    timeout(BUDGET, model.reply.closed()).await.expect("archive stops the held model stream");
    assert_eq!(engine.post_ok(path, explicit.clone()).await, receipt);
    let (status, body) = engine.post_as(&token, path, request.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "REQUEST_CONFLICT");
    assert_eq!(engine.count("SELECT count(*) FROM archive_block WHERE session_id = ?1", [session]), 1);

    engine.post_ok("/sessions/restore", json!({"session_id":session,"request_id":"restore-busy"})).await;
    assert_eq!(engine.post_ok(path, explicit).await, receipt);
    let (status, body) = engine.post_as(&token, path, request).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "REQUEST_CONFLICT");
    let restored = engine.post_ok("/sessions/status/read", json!({"session_ids":[session]})).await;
    assert_eq!(restored["items"][0]["lifecycle"], "active");
    assert_eq!(restored["items"][0]["activity"], "idle");
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [session]), 1);
    assert_eq!(engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'session.archived'", [session]), 1);
    assert_eq!(engine.count(
        "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.ended'
         AND json_extract(content, '$.outcome') = 'interrupted'",
        [session],
    ), 1);
    engine.shutdown().await;
}

#[tokio::test]
async fn current_archive_lifecycle_replays_receipts_and_hides_deleted_sessions() {
    let engine = Engine::start().await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"lifecycle-create"})).await;
    let session = created["session_id"].as_str().unwrap();
    let read_status = || engine.post_ok("/sessions/status/read", json!({"session_ids":[session]}));
    let archive = json!({"session_id":session,"request_id":"lifecycle-archive"});
    let restore = json!({"session_id":session,"request_id":"lifecycle-restore"});
    let delete = json!({"session_id":session,"request_id":"lifecycle-delete"});
    let archived = json!({"session_id":session,"request_id":"lifecycle-archive","status":"archived"});
    let restored = json!({"session_id":session,"request_id":"lifecycle-restore","status":"restored"});

    assert_eq!(engine.post_ok("/sessions/archive", archive.clone()).await, archived);
    assert_eq!(engine.post_ok("/sessions/archive", archive.clone()).await, archived);
    assert_eq!(read_status().await["items"][0]["lifecycle"], "archived");
    assert_eq!(engine.post_ok("/sessions/restore", restore.clone()).await, restored);
    assert_eq!(engine.post_ok("/sessions/restore", restore.clone()).await, restored);
    assert_eq!(read_status().await["items"][0]["lifecycle"], "active");
    assert_eq!(engine.post_ok("/sessions/archive", archive).await, archived);
    assert_eq!(read_status().await["items"][0]["lifecycle"], "active");
    assert_eq!(engine.count(
        "SELECT count(*) FROM journal AS restored JOIN journal AS archived
         ON archived.product_id = restored.product_id AND archived.session_id = restored.session_id
         AND archived.seq = json_extract(restored.content, '$.archived_seq')
         WHERE restored.session_id = ?1
           AND restored.type = 'session.restored' AND archived.type = 'session.archived'
           AND json_extract(restored.content, '$.request_id') = 'lifecycle-restore'
           AND json_extract(archived.content, '$.request_id') = 'lifecycle-archive'",
        [session],
    ), 1);

    engine.post_ok("/sessions/archive", json!({"session_id":session,"request_id":"lifecycle-archive-again"})).await;
    assert_eq!(engine.post_ok("/sessions/restore", restore).await, restored);
    assert_eq!(read_status().await["items"][0]["lifecycle"], "archived");
    assert_eq!(engine.post_ok("/sessions/delete", delete.clone()).await,
        json!({"session_id":session,"request_id":"lifecycle-delete","status":"deleted"}));
    let (status, error) = engine.post_as(&engine.token(PRODUCT_A), "/sessions/delete", delete).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["code"], "SESSION_NOT_FOUND");
    assert_eq!(read_status().await["items"][0]["result"], "not_found");
    engine.shutdown().await;
}

// ---- Sealed catalogue credentials at the same-generation intake (CF-07/CF-17) ----
//
// The product seals `models[].api_key` with the SDK `sealValue` transport envelope. The
// same-generation intake must open it with the transport key, reseal it with the master
// keyring and persist only the `$secret` form; the opened value exists only in the outbound
// `Authorization` header the Mock observes. Without a master keyring the closed-list
// position is refused at the boundary (CF-17), never downgraded to plaintext.

/// Synthetic model credential. Never a real key; asserted only through equality.
const SEALED_CATALOG_KEY: &str = "synthetic-sealed-catalog-key";

#[tokio::test]
async fn resealing_an_unchanged_config_secret_preserves_its_source() {
    let mut engine = Engine::start_with_master(Some(rand::random::<[u8; 32]>())).await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"resealed-catalog"})).await;
    let session = created["session_id"].as_str().unwrap();
    let path = "/sessions/inputs/submit";
    let mut initial = catalog_submission(session, &engine.model.url);
    initial["config"]["models"][0]["api_key"] = seal(&engine.transport, SEALED_CATALOG_KEY);
    engine.post_ok(path, initial.clone()).await;
    engine.model.next_of("fixture-wire-model").await.finish("initial reply");
    engine.wait_fact(session, "run.ended").await;

    let mut patch = json!({
        "session_id": session, "request_id": "resealed", "input": {"kind":"message", "text":"Continue"},
        "config_patch": {"models": initial["config"]["models"]},
    });
    patch["config_patch"]["models"][0]["api_key"] = seal(&engine.transport, SEALED_CATALOG_KEY);
    engine.post_ok(path, patch).await;
    let call = engine.model.next_of("fixture-wire-model").await;
    let admitted = engine.wait_fact(session, "input.received").await;
    assert_eq!(admitted["request_id"], "resealed");
    assert!(admitted.get("config_patch").is_none());
    assert_eq!(engine.count("SELECT count(*) FROM view_agent WHERE session_id = ?1 AND config_request_id = 'input-1'", [session]), 1);
    call.finish("second reply");
    engine.shutdown().await;
}

#[tokio::test]
async fn sealed_catalogue_api_key_is_admitted_resealed_and_only_reaches_the_model_call() {
    let mut engine = Engine::start_with_master(Some(rand::random::<[u8; 32]>())).await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"sealed-catalog"})).await;
    let session = created["session_id"].as_str().unwrap();
    let path = "/sessions/inputs/submit";

    let mut submission = catalog_submission(session, &engine.model.url);
    submission["request_id"] = json!("sealed-catalog-input");
    submission["config"]["models"][0]["api_key"] = seal(&engine.transport, SEALED_CATALOG_KEY);
    assert!(submission.to_string().contains("$enc"), "the fixture submits a transport envelope");

    // Admission: accepted, and the receipt never echoes the credential or the envelope.
    let receipt = engine.post_ok(path, submission.clone()).await;
    assert_eq!(receipt, json!({"request_id":"sealed-catalog-input", "status":"accepted"}));
    assert!(!receipt.to_string().contains(SEALED_CATALOG_KEY));

    // The real model call carries the opened synthetic value as a bearer token.
    let call = engine.model.next_of("fixture-wire-model").await;
    assert_eq!(call.authorization.as_deref(), Some(format!("Bearer {SEALED_CATALOG_KEY}").as_str()));
    call.finish("sealed catalogue reply");

    // Formal closure: a committed terminal outcome, not an intake rejection.
    let terminal = engine.wait_fact(session, "run.ended").await;
    assert_eq!(terminal["outcome"], "completed");
    assert_eq!(
        engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'input.rejected'", [session]),
        0,
        "a sealed credential must not be refused at intake"
    );
    assert_eq!(
        engine.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'input.received' AND instr(content, '$secret') > 0", [session]),
        1,
        "the admitted input resealed the credential as a $secret envelope"
    );

    // Durable facts keep only the `$secret` form: no transport envelope and no plaintext.
    let db = engine.database();
    let leaks: i64 = db.query_row(
        "SELECT (SELECT count(*) FROM journal WHERE session_id = ?1 AND (instr(content, '$enc') > 0 OR instr(content, ?2) > 0))
                + (SELECT count(*) FROM view_timeline WHERE session_id = ?1 AND instr(payload, ?2) > 0)
                + (SELECT count(*) FROM view_context WHERE session_id = ?1 AND instr(message, ?2) > 0)
                + (SELECT count(*) FROM view_agent WHERE session_id = ?1 AND instr(metadata, ?2) > 0)",
        [session, SEALED_CATALOG_KEY],
        |row| row.get(0),
    ).unwrap();
    drop(db);
    assert_eq!(leaks, 0, "plaintext or transport envelope reached a durable fact");

    // Public read faces never expose the credential or the transport envelope.
    let status = engine.post_ok("/sessions/status/read", json!({"session_ids":[session]})).await;
    assert_eq!(status["items"][0]["result"], "ok");
    let page = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    assert_eq!(page["snapshot"]["activity"], "idle");
    assert_eq!(page["items"].as_array().unwrap().iter().filter(|item| item["kind"] == "run" && item["outcome"] == "completed").count(), 1);
    let journal = engine.post_ok("/v1/journal", json!({"session_id":session, "agent_id":MAIN})).await;
    for (name, face) in [("status", &status), ("timeline", &page), ("journal", &journal)] {
        let text = face.to_string();
        assert!(!text.contains(SEALED_CATALOG_KEY), "{name} face leaked the credential");
        assert!(!text.contains("$enc"), "{name} face leaked the transport envelope");
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn sealed_catalogue_api_key_without_a_master_keyring_is_refused_at_the_boundary() {
    let engine = Engine::start_with_master(None).await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"no-keyring"})).await;
    let session = created["session_id"].as_str().unwrap();
    let path = "/sessions/inputs/submit";

    let mut submission = catalog_submission(session, &engine.model.url);
    submission["request_id"] = json!("no-keyring-input");
    submission["config"]["models"][0]["api_key"] = seal(&engine.transport, SEALED_CATALOG_KEY);

    let before = engine.snapshot();
    let (status, refused) = engine.post_as(&engine.token(PRODUCT_A), path, submission).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refused["error"]["code"], "INVALID_CONFIG");
    let text = refused.to_string();
    assert!(!text.contains(SEALED_CATALOG_KEY), "the refusal echoed the credential");
    assert!(!text.contains("$enc"), "the refusal echoed the transport envelope");
    assert!(!text.contains("$secret"), "the refusal blamed the stored form (CF-17 wording)");
    let after = engine.snapshot();
    let changed: Vec<&str> = FACT_TABLES.iter().copied().filter(|table| before[*table] != after[*table]).collect();
    assert!(changed.is_empty(), "a refused sealed credential changed fact tables {changed:?}");
    assert_eq!(engine.count("SELECT count(*) FROM inbox WHERE session_id = ?1", [session]), 0);
    engine.shutdown().await;

    // Control: the identical sealed credential is admitted once the deployment has a keyring.
    let mut engine = Engine::start_with_master(Some(rand::random::<[u8; 32]>())).await;
    let created = engine.post_ok("/sessions/create", json!({"request_id":"keyring-control"})).await;
    let session = created["session_id"].as_str().unwrap();
    let mut submission = catalog_submission(session, &engine.model.url);
    submission["request_id"] = json!("keyring-control-input");
    submission["config"]["models"][0]["api_key"] = seal(&engine.transport, SEALED_CATALOG_KEY);
    assert_eq!(engine.post_ok(path, submission).await, json!({"request_id":"keyring-control-input", "status":"accepted"}));
    let call = engine.model.next_of("fixture-wire-model").await;
    assert_eq!(call.authorization.as_deref(), Some(format!("Bearer {SEALED_CATALOG_KEY}").as_str()));
    call.finish("control reply");
    assert_eq!(engine.wait_fact(session, "run.ended").await["outcome"], "completed");
    engine.shutdown().await;
}
