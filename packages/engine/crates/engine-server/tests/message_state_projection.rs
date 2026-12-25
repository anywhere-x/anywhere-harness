// @proves SK-03
// @scenario message-state-projection@b1f1b8f014b2c6ff
// @scenario sdk-entry@04efaec07c7e23c7
// @scenario http-session-mutations-require-principal@3bc0d88ab7065d23
//! Product inputs resolve the session's main agent and deduplicate while queued.
//! Rejected requests leave the inbox untouched. A consumed input is observable
//! by its original request ID and a new submission may reuse that ID.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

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

const BUDGET: Duration = Duration::from_secs(40);
const OWNER: &str = "state-owner";
const OTHER: &str = "state-other";
const MAIN: &str = "m";
const SUBMIT: &str = "/sessions/inputs/submit";

fn model(base_url: &str, name: &str) -> Value {
    json!({"id":name,"provider":"openai-responses","name":name,"base_url":base_url,
        "context_window_tokens":32768,"max_tokens":1024,"input_types":["text/plain"],
        "timeout_s":60,"max_retries":0})
}

struct Engine {
    _dir: TempDir,
    child: Child,
    url: String,
    client: Client,
    keys: BTreeMap<String, RsaPrivateKey>,
    db_path: std::path::PathBuf,
    workspace: std::path::PathBuf,
    model: MockModel,
    /// Model turns withheld on purpose so their Runs stay in flight.
    held: Vec<Turn>,
}

impl Engine {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("message-state.db");
        let workspace_root = dir.path().join("workspace");
        fs::create_dir(&workspace_root).unwrap();
        let config = dir.path().join("engine.json");
        fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"allow",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM},
            "components":{
                "store":{"type":"sqlite","config":{"path":database}},
                "message_bus":{"type":"in_process"},
            },
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment())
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
        for product in [OWNER, OTHER] {
            let registered: Value = client
                .post(format!("{url}/v1/products"))
                .json(&json!({"product_id":product,"name":"Message state fixture"}))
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
        Self {
            _dir: dir,
            child,
            url,
            client,
            keys,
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

    fn database(&self) -> Connection {
        let db = Connection::open_with_flags(&self.db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
    }

    /// A read-write connection for arranging fixture preconditions the HTTP
    /// surface cannot build (a dispatched-but-not-created view row, product
    /// status changes).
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

    fn scalar(&self, sql: &str, params: impl rusqlite::Params) -> Option<String> {
        self.database()
            .query_row(sql, params, |row| row.get(0))
            .ok()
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

    fn inbox_rows(&self, session: &str, agent: &str) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2",
            [session, agent],
        )
    }

    async fn assert_rejected(
        &self,
        product: &str,
        body: Value,
        expected: StatusCode,
        code: &str,
    ) {
        let (status, response) = self.post_as(product, SUBMIT, body).await;
        assert_eq!(status, expected, "{response}");
        assert_eq!(response["error"]["code"], code);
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

    fn finish(self, text: &str) {
        self.reply
            .try_send(event("response.output_text.delta", json!({"delta":text})))
            .unwrap();
        self.complete();
    }

    fn complete(self) {
        self.reply
            .try_send(event("response.completed", json!({"response":{"status":"completed"}})))
            .unwrap();
    }
}

fn message_body(session: &str, request_id: &str, text: &str) -> Value {
    json!({
        "session_id":session,"request_id":request_id,
        "input":{"kind":"message","text":text},
    })
}

#[tokio::test]
async fn messages_are_admitted_strictly_from_the_agent_state_view() {
    let mut engine = Engine::start().await;
    let model_url = engine.model.url.clone();
    let plain = json!({
        "agent":{"name":"fixture","model_policy":{"model_id":"state-main"},"tools":[]},
        "models":[model(&model_url, "state-main")],
        "permission":{"preset":"readonly"},
    });

    // ---- A legal message to the own main agent is delivered and wakes a run.
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"create-main"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    let mut first = message_body(&session, "first-task", "run one fixture task");
    first["config"] = plain;
    let receipt = engine.post_ok(SUBMIT, first).await;
    assert_eq!(receipt, json!({"request_id":"first-task","status":"accepted"}));
    let turn = engine.model.next_of("state-main").await;
    turn.finish("first task answered");
    let ended = engine
        .eventually("first run completed", |db| {
            let raw: Option<String> = db
                .query_row(
                    "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
                     AND type = 'run.ended' ORDER BY seq DESC LIMIT 1",
                    [&session, MAIN],
                    |row| row.get(0),
                )
                .ok();
            raw.map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
        })
        .await;
    assert_eq!(ended["outcome"], "completed", "the first delivery advanced a real run");
    assert_eq!(engine.inbox_rows(&session, MAIN), 0, "a consumed run leaves no inbox row");

    // The first input has been read. The same ID can now submit a new input.
    let busy_receipt = engine.post_ok(
        SUBMIT,
        message_body(&session, "first-task", "hold the second run open"),
    ).await;
    assert_eq!(busy_receipt, receipt);
    let hang = engine.model.next_of("state-main").await;
    assert!(hang.request["input"].to_string().contains("hold the second run open"));
    engine.held.push(hang);
    engine.wait_status(&session, MAIN, "running").await;
    let pending = json!({
        "session_id": &session,
        "request_id": "pending-task",
        "input": {"kind":"message", "text":"Wait for the busy agent"},
    });
    let pending_receipt = engine.post_ok(SUBMIT, pending.clone()).await;
    assert_eq!(pending_receipt, json!({"request_id":"pending-task", "status":"accepted"}));
    assert_eq!(engine.inbox_rows(&session, MAIN), 1, "the pending message waits in the inbox");
    assert_eq!(engine.post_ok(SUBMIT, pending.clone()).await, pending_receipt);
    let mut rewritten = pending;
    rewritten["input"]["text"] = json!("Rewritten body");
    assert_eq!(engine.post_ok(SUBMIT, rewritten).await, pending_receipt);
    assert_eq!(engine.inbox_rows(&session, MAIN), 1);
    assert_eq!(
        engine.count(
            "SELECT COUNT(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2
             AND request_id = 'pending-task' AND body = 'Wait for the busy agent'",
            [&session, MAIN],
        ),
        1,
        "same-number submission preserves the original pending input"
    );

    // Withdraw the pending input before stopping the held run.
    let withdrawn = engine.post_ok("/sessions/inputs/withdraw", json!({
        "session_id": &session,
        "input_request_id": "pending-task",
    })).await;
    assert_eq!(withdrawn, json!({"input_request_id":"pending-task", "status":"withdrawn"}));
    let timeline = engine.post_ok("/sessions/timeline/read", json!({"session_id":&session})).await;
    let run_id = timeline["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    let stopped = engine
        .post_ok("/sessions/stop", json!({"session_id":&session,"run_id":run_id}))
        .await;
    assert_eq!(stopped, json!({"status":"accepted","run_id":run_id}));
    engine.wait_status(&session, MAIN, "idle").await;
    engine.quiesce(&session).await;
    assert_eq!(engine.inbox_rows(&session, MAIN), 0, "nothing is left to wake");

    for target in ["missing-session", &session.to_uppercase()] {
        engine.assert_rejected(
            OWNER,
            message_body(target, "blocked-session", "unavailable session"),
            StatusCode::NOT_FOUND,
            "SESSION_NOT_FOUND",
        ).await;
        assert_eq!(engine.inbox_rows(target, MAIN), 0);
    }

    let mut dispatch = message_body(&session, "dispatch-child", "dispatch one child");
    dispatch["config"] = json!({
        "agent":{"name":"fixture","model_policy":{"model_id":"state-main"},
            "tools":["DispatchSubagent"]},
        "models":[model(&model_url, "state-main"),model(&model_url, "state-child")],
        "subagents":[{"name":"worker","description":"Fixture worker",
            "model_policy":{"model_id":"state-child"}}],
        "permission":{"preset":"workspace_default","name":"Fixture parent"},
        "workspaces":{"active":"current","list":[
            {"id":"current","path":engine.workspace,"device":"host-ref"}]},
        "devices":{"list":[{"id":"host-ref","type":"local","root":engine.workspace}]},
    });
    engine.post_ok(SUBMIT, dispatch).await;
    let park = engine.model.next_of("state-main").await;
    park.tool(
        "dispatch-call",
        "DispatchSubagent",
        &json!({"template":"worker","task_title":"Fixture dispatch","task":"Work on the fixture"}),
    );
    let parent_boundary = engine.model.next_of("state-main").await;
    parent_boundary.finish("dispatch accepted at the boundary");
    let child_turn = engine.model.next_of("state-child").await;
    child_turn.finish("child finished its fixture task");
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
    let collected = engine.model.next_of("state-main").await;
    collected.finish("parent collected the child result");
    engine.wait_status(&session, MAIN, "idle").await;
    engine
        .eventually("child went idle", |db| {
            let current: String = db
                .query_row(
                    "SELECT status FROM view_agent WHERE session_id = ?1 AND agent_id = ?2
                     AND creation_state = 'created' AND parent_agent_id IS NOT NULL",
                    [&session, &child],
                    |row| row.get(0),
                )
                .ok()?;
            (current == "idle").then_some(())
        })
        .await;
    let mut child_target = message_body(&session, "blocked-child", "explicit child target");
    child_target["agent_id"] = json!(child);
    engine.assert_rejected(
        OWNER, child_target, StatusCode::BAD_REQUEST, "INVALID_ARGUMENT",
    ).await;
    assert_eq!(engine.inbox_rows(&session, &child), 0);

    engine.assert_rejected(
        OTHER,
        message_body(&session, "blocked-foreign", "foreign product"),
        StatusCode::NOT_FOUND,
        "SESSION_NOT_FOUND",
    ).await;

    // ---- Missing and dead credentials are authentication failures.
    let (status, body) = engine
        .post_raw(
            None,
            SUBMIT,
            message_body(&session, "blocked-anonymous", "no credentials"),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"]["code"], "UNAUTHORIZED");
    engine.writable_database().execute(
        "UPDATE products SET status = 'disabled' WHERE id = ?1",
        [OWNER],
    )
    .unwrap();
    let (status, body) = engine
        .post_as(
            OWNER,
            SUBMIT,
            message_body(&session, "blocked-revoked", "revoked credentials"),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"]["code"], "UNAUTHORIZED", "a revoked product cannot deliver");
    assert_eq!(engine.inbox_rows(&session, MAIN), 0, "no rejected send ever wrote an inbox row");

    engine.shutdown().await;
}

#[tokio::test]
async fn input_submission_distinguishes_owned_archives_from_inaccessible_sessions() {
    let engine = Engine::start().await;
    // ---- An archived session moved its agents out of the hot view.
    let archived_created = engine
        .post_ok("/sessions/create", json!({"request_id":"create-archived"}))
        .await;
    let archived = archived_created["session_id"].as_str().unwrap().to_owned();
    let archived_receipt = engine
        .post_ok("/sessions/archive", json!({"session_id":&archived, "request_id":"archive-session"}))
        .await;
    assert_eq!(archived_receipt["status"], "archived");
    let archived_view: Option<String> = engine.scalar(
        "SELECT creation_state FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
        [&archived, MAIN],
    );
    assert_eq!(archived_view, None, "archiving moves the agent out of the hot view");
    engine.assert_rejected(
        OWNER,
        message_body(&archived, "blocked-archived", "archived session"),
        StatusCode::BAD_REQUEST,
        "SESSION_ARCHIVED",
    ).await;
    assert_eq!(engine.inbox_rows(&archived, MAIN), 0);

    engine.assert_rejected(
        OTHER,
        message_body(&archived, "blocked-foreign-archive", "foreign archived session"),
        StatusCode::NOT_FOUND,
        "SESSION_NOT_FOUND",
    ).await;
    engine.shutdown().await;
}

// DI-03: HTTP session mutations require product authentication. A missing
// Authorization header leaves the inbox and persisted session history intact.
#[tokio::test]
async fn unauthenticated_http_mutations_leave_the_session_unchanged() {
    let mut engine = Engine::start().await;

    // A session with an authenticated creator: created through the product
    // surface with OWNER's signed credentials.
    let created = engine
        .post_ok("/sessions/create", json!({"request_id":"principal-create"}))
        .await;
    let session = created["session_id"].as_str().unwrap().to_owned();
    assert_eq!(engine.count(
        "SELECT COUNT(*) FROM view_agent WHERE session_id = ?1 AND product_id = ?2",
        [&session, OWNER],
    ), 1, "the session has an authenticated creator");
    let mut seed = message_body(&session, "principal-seed", "Publish a fork checkpoint.");
    seed["config"] = json!({
        "agent":{"model_policy":{"model_id":"principal-model"},"tools":[]},
        "models":[model(&engine.model.url, "principal-model")],
        "permission":{"preset":"readonly"},
    });
    let accepted = engine.post_ok(SUBMIT, seed).await;
    assert_eq!(accepted, json!({"status":"accepted","request_id":"principal-seed"}));
    engine.model.next_of("principal-model").await.finish("Fixture answered");
    engine.wait_status(&session, MAIN, "idle").await;
    let timeline = engine.post_ok("/sessions/timeline/read", json!({"session_id":session})).await;
    let checkpoint = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run")
        .and_then(|item| item["fork_checkpoint_id"].as_str())
        .expect("completed fixture Run publishes a fork checkpoint");
    let creation_facts = |engine: &Engine| {
        engine.count(
            "SELECT COUNT(*) FROM journal WHERE session_id = ?1 AND type = 'session.created' AND seq = 1",
            [&session],
        )
    };
    let creation_digest = |engine: &Engine| {
        engine.scalar(
            "SELECT content || '|' || source_key FROM journal WHERE session_id = ?1 AND type = 'session.created' AND seq = 1",
            [&session],
        )
    };
    assert_eq!(creation_facts(&engine), 1);
    let creation_before = creation_digest(&engine);
    assert!(creation_before.is_some());
    let journal_before = engine.count(
        "SELECT COUNT(*) FROM journal WHERE session_id = ?1",
        [&session],
    );

    // 1. Send a message without a principal.
    let (status, body) = engine
        .post_raw(
            None,
            SUBMIT,
            message_body(&session, "principal-send", "no principal"),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "no principal: {body}");
    assert_eq!(body["error"]["code"], "UNAUTHORIZED");
    assert_eq!(engine.inbox_rows(&session, MAIN), 0, "a refused send writes no inbox row");

    // 2. Retry the create request without a principal. The request id is the
    //    one the authenticated creator used, so a trusted path would answer
    //    with the original creation receipt for the protected session.
    let (status, body) = engine
        .post_raw(None, "/sessions/create", json!({"request_id":"principal-create"}))
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "no principal: {body}");
    assert_eq!(body["error"]["code"], "UNAUTHORIZED");
    assert!(
        body.get("session_id").is_none(),
        "the refusal must not disclose the protected session: {body}"
    );

    // 3. Fork from the session without a principal.
    let (status, body) = engine
        .post_raw(
            None,
            "/sessions/fork",
            json!({"session_id":session,"request_id":"principal-fork","checkpoint_id":checkpoint}),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "no principal: {body}");
    assert_eq!(body["error"]["code"], "UNAUTHORIZED");

    // 4. Persistent facts after the refusals: inbox empty, the one creation
    //    fact unchanged, no other fact added, and no forked session exists.
    assert_eq!(engine.inbox_rows(&session, MAIN), 0);
    assert_eq!(creation_facts(&engine), 1, "no creation fact added");
    assert_eq!(creation_digest(&engine), creation_before, "the creation fact is not rewritten");
    assert_eq!(
        engine.count("SELECT COUNT(*) FROM journal WHERE session_id = ?1", [&session]),
        journal_before,
        "no journal fact added"
    );
    assert_eq!(
        engine.count("SELECT COUNT(*) FROM view_agent WHERE creation_state = 'created'", []),
        1,
        "no forked session came into existence"
    );
    assert_eq!(
        engine.count(
            "SELECT COUNT(*) FROM journal WHERE source_key IN ('principal-send', 'principal-fork')",
            []
        ),
        0,
        "neither refused request id left a fact anywhere"
    );

    engine.shutdown().await;
}
