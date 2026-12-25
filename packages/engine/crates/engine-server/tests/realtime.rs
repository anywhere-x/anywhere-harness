// @proves SK-09 SK-13 SV-03 MB-08
// @scenario product-timeline-mix@38555eac2f6f7701
// @scenario sse-reconnect@2c475b6971818cdb
// @scenario realtime-live-delivery@b169397fc733677a
// @scenario same-device-workspaces@d8572643df44199b
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    num::NonZeroU16,
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, SystemTime},
};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, ProductSource, ProductStore,
        SessionAdmission,
    },
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::{EncodePublicKey, LineEnding},
    signature::{SignatureEncoding, Signer},
};
use serde_json::{Value, json};
use sha2::Sha256;

const OWNER: &str = "realtime-owner";
const OTHER: &str = "realtime-other";
const IO_BUDGET: Duration = Duration::from_secs(6);

struct Engine {
    child: Child,
    address: SocketAddr,
}

impl Engine {
    fn start(directory: &Path) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ANYWHERE_")
            {
                command.env_remove(key);
            }
        }
        let child = command
            .env("ANYWHERE_DEPLOYMENT", "single")
            .env("ANYWHERE_TRANSPORT_PRIVATE_KEY_PEM", fixture_transport_key::TRANSPORT_KEY_PEM)
            .current_dir(directory)
            .args([
                "--config",
                "",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--parent-control",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("start isolated engine");
        let mut engine = Self {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
        };
        let stdout = engine.child.stdout.take().unwrap();
        let (sender, receiver) = mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
            let _ = sender.send(result);
        });
        let line = receiver
            .recv_timeout(Duration::from_secs(20))
            .unwrap()
            .unwrap();
        engine.address = line
            .trim_end()
            .strip_prefix("Engine started: http://")
            .expect("engine listener announcement")
            .parse()
            .unwrap();
        assert!(engine.address.ip().is_loopback());
        engine
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        last_id: Option<&str>,
        data: Value,
    ) -> Reply {
        let mut client = TcpStream::connect_timeout(&self.address, IO_BUDGET).unwrap();
        client.set_read_timeout(Some(IO_BUDGET)).unwrap();
        client.set_write_timeout(Some(IO_BUDGET)).unwrap();
        let data = if method == "GET" {
            Vec::new()
        } else {
            serde_json::to_vec(&data).unwrap()
        };
        write!(client, "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n", self.address, data.len()).unwrap();
        if let Some(token) = token {
            write!(client, "Authorization: Bearer {token}\r\n").unwrap();
        }
        if let Some(last_id) = last_id {
            write!(client, "Last-Event-ID: {last_id}\r\n").unwrap();
        }
        client.write_all(b"\r\n").unwrap();
        client.write_all(&data).unwrap();
        Reply::from_socket(client)
    }

    fn opening(&self, token: &str, session: &str) -> Value {
        let mut reply = self.request("POST", "/sessions/timeline/read", Some(token), None,
            json!({"session_id":session,"agent_id":"m"}));
        assert_eq!(reply.status, 200);
        let mut body = String::new();
        reply.socket.read_to_string(&mut body).unwrap();
        serde_json::from_str(&body).unwrap()
    }

    fn subscribe(&self, token: &str, session: &str, cursor: &Value) -> Reply {
        let reply = self.request("POST", "/sessions/updates/subscribe", Some(token), None,
            json!({"session_id":session,"agent_id":"m","observation_cursor":cursor}));
        assert_eq!(reply.status, 200);
        assert!(reply.is_event_stream);
        assert!(reply.is_chunked);
        reply
    }

    fn observe(&self, token: &str, session: &str) -> (Value, Reply) {
        let opening = self.opening(token, session);
        let mut stream = self.subscribe(token, session, &opening["observation_cursor"]);
        stream.frame("live_snapshot");
        (opening, stream)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Reply {
    socket: BufReader<TcpStream>,
    status: u16,
    is_event_stream: bool,
    is_chunked: bool,
    chunk_buffer: Vec<u8>,
}

impl Reply {
    fn from_socket(socket: TcpStream) -> Self {
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        socket.read_line(&mut line).unwrap();
        let status = line.split_whitespace().nth(1).unwrap().parse().unwrap();
        let mut is_event_stream = false;
        let mut is_chunked = false;
        loop {
            line.clear();
            assert!(socket.read_line(&mut line).unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("Content-Type") {
                is_event_stream = value.trim() == "text/event-stream";
            }
            if name.eq_ignore_ascii_case("Transfer-Encoding") {
                is_chunked = value.trim() == "chunked";
            }
        }
        Self {
            socket,
            status,
            is_event_stream,
            is_chunked,
            chunk_buffer: Vec::new(),
        }
    }

    fn next_event(&mut self) -> io::Result<Option<Event>> {
        loop {
            if let Some(end) = self
                .chunk_buffer
                .windows(2)
                .position(|bytes| bytes == b"\n\n")
            {
                let frame = self.chunk_buffer.drain(..end + 2).collect::<Vec<_>>();
                let frame = std::str::from_utf8(&frame).unwrap();
                let mut event = None;
                let mut data = None;
                let mut id = None;
                for line in frame.lines() {
                    if let Some(kind) = line.strip_prefix("event: ") {
                        event = Some(kind);
                    }
                    if let Some(raw) = line.strip_prefix("data: ") {
                        data = Some(serde_json::from_str(raw).unwrap());
                    }
                    if let Some(raw_id) = line.strip_prefix("id: ") {
                        id = Some(raw_id.to_owned());
                    }
                }
                if let Some(kind) = event {
                    return Ok(Some(Event {
                        kind: kind.to_owned(),
                        data: data.unwrap(),
                        id,
                    }));
                }
                continue;
            }
            let mut length = String::new();
            if self.socket.read_line(&mut length)? == 0 {
                return Ok(None);
            }
            let length = usize::from_str_radix(length.trim_end(), 16).unwrap();
            if length == 0 {
                return Ok(None);
            }
            assert!(length <= 16 * 1024 * 1024);
            let previous = self.chunk_buffer.len();
            self.chunk_buffer.resize(previous + length, 0);
            self.socket.read_exact(&mut self.chunk_buffer[previous..])?;
            let mut end = [0; 2];
            self.socket.read_exact(&mut end)?;
            assert_eq!(end, *b"\r\n");
        }
    }

    fn frame(&mut self, expected_kind: &str) -> Event {
        let event = self.next_event().unwrap().expect("observation frame");
        assert!(event.kind == expected_kind);
        assert_eq!(event.id.is_some(), event.kind == "update");
        event
    }
}

struct Event {
    kind: String,
    data: Value,
    id: Option<String>,
}

impl Event {
    /// A view of a put frame's entry: the data plus the item, so entry-field assertions keep
    /// their old spelling (`event.data["kind"]`, `["item_id"]`, ...).
    fn with_item(self, item: Value) -> Self {
        let mut data = self.data;
        if let Value::Object(fields) = &mut data {
            if let Some(inner) = item.as_object() {
                for (key, value) in inner {
                    if key != "key" {
                        fields.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        Self { data, ..self }
    }
}

/// The put entry of a `live` frame, when the frame is one.
fn live_put_item(event: &Event) -> Option<Value> {
    (event.kind == "live")
        .then(|| event.data["op"]["put"]["item"].clone())
        .filter(|item| item.is_object())
}

/// The append member of a `live` frame, when the frame is one.
fn live_append(event: &Event) -> Option<Value> {
    (event.kind == "live")
        .then(|| event.data["op"]["append"].clone())
        .filter(|append| append.is_object())
}

fn token(signer: &SigningKey<Sha256>, product: &str) -> String {
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss":product,"aud":"anywhere-engine","iat":now,"exp":now+90,
            "product_auth_version":"1","product_key_version":"1",
        })
        .to_string(),
    );
    let input = format!("{header}.{claims}");
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(signer.sign(input.as_bytes()).to_bytes())
    )
}

async fn session(store: &SqliteProvider, id: &str) -> String {
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: ProductSource {
                    product_id: OWNER,
                    product_auth_version: 1,
                    product_key_version: 1,
                    expires_at: f64::MAX,
                },
                request_id: id,
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh fixture session")
    };
    session
}

// @scenario sse-concurrent-http-admission@c1254e3b296420a9
#[tokio::test]
async fn active_observers_leave_room_for_parallel_http_connections() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&directory.path().join("engine.db"), NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "Fixture", &public).await.unwrap();
    let session_id = session(&store, "parallel-http").await;
    let product_token = token(&SigningKey::new(key), OWNER);
    let engine = Engine::start(directory.path());

    let observers = (0..200)
        .map(|_| {
            engine.observe(&product_token, &session_id).1
        })
        .collect::<Vec<_>>();

    // Hold the control sockets open for the entire burst. Reusing them or
    // sending Connection: close would hide exhaustion of the listener budget.
    let mut controls = Vec::new();
    for _ in 0..200 {
        let mut socket = TcpStream::connect_timeout(&engine.address, IO_BUDGET).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        socket.set_write_timeout(Some(IO_BUDGET)).unwrap();
        // This endpoint is served from memory, so the test isolates HTTP admission.
        write!(socket, "GET /v1/transport-key HTTP/1.1\r\nHost: {}\r\n\r\n", engine.address).unwrap();
        controls.push(BufReader::new(socket));
    }
    for (index, socket) in controls.iter_mut().enumerate() {
        let mut status = String::new();
        socket.read_line(&mut status).unwrap_or_else(|error| {
            panic!("ordinary HTTP connection {} did not receive a response: {error}", index + 1)
        });
        assert!(status.starts_with("HTTP/1.1 200 "), "{status:?}");
    }
    for observer in observers {
        let socket = observer.socket.get_ref();
        socket.set_nonblocking(true).unwrap();
        match socket.peek(&mut [0]) {
            Ok(bytes) => assert!(bytes > 0, "observer closed during HTTP burst"),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock),
        }
    }
}

// @scenario committed-docs-coverage@639fea2d278e8bfe
#[tokio::test]
async fn opens_isolated_http_observers_resumes_updates_and_terminates_on_key_rotation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    for product in [OWNER, OTHER] {
        store
            .product_put(product, "Fixture", &public)
            .await
            .unwrap();
    }
    let first = session(&store, "first").await;
    let second = session(&store, "second").await;
    let signer = SigningKey::new(key);
    let owner = token(&signer, OWNER);
    let other = token(&signer, OTHER);
    let engine = Engine::start(directory.path());

    let mut ready = engine.request("GET", "/readyz", None, None, Value::Null);
    let mut json_reply = String::new();
    ready.socket.read_to_string(&mut json_reply).unwrap();
    let value: Value = serde_json::from_str(&json_reply).unwrap();
    assert_eq!(value["checks"]["realtime"], true);

    let baseline = engine.opening(&owner, &first);
    let unavailable = engine.request(
        "POST",
        "/sessions/updates/subscribe",
        Some(&other),
        None,
        json!({"session_id":first,"agent_id":"m","observation_cursor":baseline["observation_cursor"]}),
    );
    assert_eq!(unavailable.status, 400);
    assert!(!unavailable.is_event_stream);
    let malformed = engine.request(
        "POST",
        "/sessions/updates/subscribe",
        Some(&owner),
        None,
        json!([first, "m"]),
    );
    assert_eq!(malformed.status, 400);
    assert!(!malformed.is_event_stream);
    let mut observed = engine.subscribe(&owner, &first, &baseline["observation_cursor"]);
    assert_eq!(observed.frame("live_snapshot").data["items"], json!([]));
    let (idle_base, mut idle) = engine.observe(&owner, &second);
    assert_eq!(idle_base["items"], json!([]));

    // A loopback listener bounds the model destination without requiring an external service.
    let model = TcpListener::bind("127.0.0.1:0").unwrap();
    let sent = engine.request("POST", "/sessions/inputs/submit", Some(&owner), None, json!({
        "session_id":first,"request_id":"intake","input":{"kind":"message","text":"synthetic input"},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("http://{}/v1",model.local_addr().unwrap()),"timeout_s":2,"max_retries":0}],
            "permission":{"preset":"workspace_default"},
        },
    }));
    assert_eq!(sent.status, 200);
    let new = observed.frame("update");
    let revision = new.data["snapshot"]["agents"][0]["rev"].as_i64().unwrap();
    assert!(revision > baseline["snapshot"]["agents"][0]["rev"].as_i64().unwrap());
    let mut resumed = engine.subscribe(&owner, &first, &baseline["observation_cursor"]);
    resumed.frame("live_snapshot");
    assert!(resumed.frame("update").data["snapshot"]["agents"][0]["rev"].as_i64().unwrap() >= revision);

    idle.socket
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let idle_result = idle.next_event();
    assert!(
        matches!(idle_result, Err(error) if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut))
    );
    idle.socket
        .get_ref()
        .set_read_timeout(Some(IO_BUDGET))
        .unwrap();
    let sql = rusqlite::Connection::open(path).unwrap();
    sql.execute(
        "UPDATE products SET product_key_version = 2 WHERE id = ?1",
        [OWNER],
    )
    .unwrap();
    assert_eq!(idle.frame("closed").data["reason"], "access_revoked");
    assert!(idle.next_event().unwrap().is_none());
    let revoked = engine.request(
        "POST",
        "/sessions/updates/subscribe",
        Some(&owner),
        None,
        json!({"session_id":second,"agent_id":"m","observation_cursor":idle_base["observation_cursor"]}),
    );
    assert_eq!(revoked.status, 401);
}

// @scenario workspace-message-config@e6d3f749024d905a
#[tokio::test]
async fn applied_workspace_matches_history_and_updates_across_message_switches() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(
        &directory.path().join("engine.db"),
        NonZeroU16::new(4).unwrap(),
    )
    .await
    .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "Fixture", &public).await.unwrap();
    let session = session(&store, "workspace-readback").await;
    let owner = token(&SigningKey::new(key), OWNER);
    let engine = Engine::start(directory.path());
    let (opening, mut stream) = engine.observe(&owner, &session);
    assert!(opening["snapshot"]["agents"][0]["workspace"].is_null());

    let workspace_a = json!({
        "id":"workspace-a", "root_uri":"file://fixture-device/work/a", "name":"Workspace A",
    });
    let workspace_b = json!({"id":"workspace-b", "root_uri":"file://fixture-device/work/b"});
    let both = vec![workspace_a, workspace_b.clone()];
    let mut before_removal = None;
    for (request, active, cwd, workspaces) in [
        ("select-b", "workspace-b", "/work/b", both.clone()),
        ("select-a", "workspace-a", "/work/a", both),
        ("remove-a-select-b", "workspace-b", "/work/b", vec![workspace_b]),
    ] {
        let model = GatedModel::start(TEXT_FRAGMENT);
        let sent = engine.request("POST", "/sessions/inputs/submit", Some(&owner), None, json!({
            "session_id": session, "request_id": request, "input":{"kind":"message","text":"fixture"},
            "config": {
                "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses", "name":"fixture",
                    "base_url":format!("http://{}/v1", model.address), "timeout_s":20, "max_retries":0}],
                "permission":{"preset":"workspace_default"},
                "devices": {"list":[{"id":"fixture-device", "root":"/", "type":"local"}]},
                "workspaces": {"active":active, "list":workspaces},
            },
        }));
        assert_eq!(sent.status, 200);
        model.emit.send(()).unwrap();
        model.finish.send(ModelFinish::Complete).unwrap();
        let applied = (0..24)
            .find_map(|_| {
                let event = stream.next_event().unwrap().expect("workspace docs");
                (event.kind == "update" && event.data["snapshot"]["agents"][0]["config_request_id"] == request
                    && event.data["snapshot"]["agents"][0]["status"] == "idle")
                    .then_some(event)
            })
            .expect("docs carries the consumed config through the terminal state");
        model.worker.join().unwrap();
        let mut expected_list = vec![json!({"id":"workspace-b", "cwd":"/work/b", "device":"fixture-device",
            "root_uri":"file://fixture-device/work/b", "cwd_uri":"file://fixture-device/work/b"})];
        if request != "remove-a-select-b" {
            expected_list.insert(0, json!({
                "id":"workspace-a", "cwd":"/work/a", "device":"fixture-device", "name":"Workspace A",
                "root_uri":"file://fixture-device/work/a", "cwd_uri":"file://fixture-device/work/a",
            }));
        }
        let expected = json!({"id":active, "cwd":cwd, "cwd_uri":format!("file://fixture-device{cwd}"), "list":expected_list});
        let history = engine.opening(&owner, &session);
        assert_eq!(history["snapshot"]["agents"][0]["workspace"], expected);
        assert_eq!(applied.data["snapshot"]["agents"][0]["workspace"], expected);

        if request == "select-a" {
            before_removal = Some(expected);
        }
    }
    let history = engine.opening(&owner, &session);
    let last_run = &history["snapshot"]["agents"][0]["last_completed"]["run_id"];
    let checkpoint = history["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == *last_run)
        .and_then(|item| item["rewind_checkpoint_id"].as_str())
        .expect("the run that removed workspace A has a rewind checkpoint");
    let mut reply = engine.request("POST", "/sessions/rewind", Some(&owner), None, json!({
        "session_id":session, "request_id":"rewind-workspace-removal", "checkpoint_id":checkpoint,
    }));
    let mut response = String::new();
    reply.socket.read_to_string(&mut response).unwrap();
    assert_eq!(reply.status, 200, "{response}");
    let rewound = engine.opening(&owner, &session);
    assert_eq!(rewound["snapshot"]["agents"][0]["workspace"], before_removal.unwrap());
    assert_eq!(rewound["snapshot"]["agents"][0]["config_request_id"], "select-a");
}

// @proves R-09 SV-13
#[tokio::test]
async fn streams_real_model_progress_before_the_confirmed_timeline() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(
        &directory.path().join("engine.db"),
        NonZeroU16::new(4).unwrap(),
    )
    .await
    .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    store.product_put(OWNER, "Fixture", &public).await.unwrap();
    let session = session(&store, "progress").await;
    let owner = token(&SigningKey::new(key), OWNER);
    let engine = Engine::start(directory.path());
    let model = GatedModel::start(TEXT_FRAGMENT);
    let (initial, mut stream) = engine.observe(&owner, &session);
    send_to_model(&engine, &owner, &session, model.address);
    model.emit.send(()).unwrap();
    let first = (0..24)
        .find_map(|_| {
            let event = stream.next_event().unwrap().expect("model progress event");
            let item = live_put_item(&event);
            (event.kind == "live" && item.as_ref().is_some_and(|item| item["kind"] == "assistant_text"))
                .then(|| event.with_item(item.unwrap()))
        })
        .expect("model text becomes observable while the model is still streaming");
    assert_eq!(first.data["step"], 1);
    assert!(
        first.data["text"]
            .as_str()
            .is_some_and(|text| !text.is_empty())
    );
    let run_id = first.data["run_id"].as_str().unwrap();
    let first_text = first.data["text"].as_str().unwrap();
    let item_id = first.data["item_id"].as_str().unwrap().to_owned();
    let count = 256;
    let delta = json!({"type": "response.output_text.delta", "delta": "字"});
    let burst = format!("event: response.output_text.delta\ndata: {delta}\n\n").repeat(count);
    model.delta.send(burst.into_bytes()).unwrap();
    let expected = format!("{first_text}{}", "字".repeat(count));
    // The frames are incremental now: the observer folds the appends itself, exactly the
    // way the SDK applier does, and the ordered-prefix guarantee is stated on the fold.
    let mut folded = first_text.to_owned();
    let complete_live = (0..(count + 24)).find_map(|_| {
        let event = stream.next_event().unwrap().expect("model progress during the burst");
        if event.kind != "live" {
            return None;
        }
        if let Some(append) = live_append(&event) {
            if append["key"].as_str() != Some(item_id.as_str()) {
                return None;
            }
            folded.push_str(append["text"].as_str().unwrap());
            assert!(expected.starts_with(&folded), "preview preserves the ordered prefix");
            return (folded == expected).then_some(event);
        }
        None
    }).expect("the entire burst arrives before the model can finish");
    model.finish.send(ModelFinish::Complete).unwrap();
    let docs = (0..24)
        .find_map(|_| {
            let event = stream
                .next_event()
                .unwrap()
                .expect("committed timeline event");
            let contains_model = event.data["upsert_items"].as_array().is_some_and(|timeline| {
                timeline.iter().any(|entry| {
                    entry["kind"] == "assistant_message"
                        && entry["run_id"] == run_id
                        && entry["step"] == 1
                })
            });
            (event.kind == "update" && contains_model).then_some(event)
        })
        .expect("the committed timeline carries the same run and step");
    assert!(docs.data["snapshot"]["agents"][0]["rev"].as_i64().unwrap() > initial["snapshot"]["agents"][0]["rev"].as_i64().unwrap());
    let timeline = docs.data["upsert_items"].as_array().unwrap();
    assert!(timeline.iter().any(|entry| {
        entry["kind"] == "run"
            && entry["run_id"] == run_id
            && entry["stop_reason"]["kind"] == "model_completed"
    }), "the final reply and Run conclusion must arrive in the same update");
    model.worker.join().unwrap();
}

// @scenario live-tool-call-preparation@5005fbe0b5d03684
#[tokio::test]
async fn stop_persists_tool_only_partial_and_cancels_the_model_request() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(
        &directory.path().join("engine.db"),
        NonZeroU16::new(4).unwrap(),
    )
    .await
    .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    store.product_put(OWNER, "Fixture", &public).await.unwrap();
    let session = session(&store, "stop-tool-only").await;
    let owner = token(&SigningKey::new(key), OWNER);
    let engine = Engine::start(directory.path());
    let model = GatedModel::start(TOOL_FRAGMENT);
    let (_, mut stream) = engine.observe(&owner, &session);
    send_to_model(&engine, &owner, &session, model.address);

    let attempt = (0..24)
        .find_map(|_| {
            let event = stream.next_event().unwrap().expect("model attempt");
            let item = live_put_item(&event);
            (event.kind == "live"
                && item.as_ref().is_some_and(|item| item["kind"] == "model_attempt"))
            .then(|| item.unwrap())
        })
        .expect("model attempt before first fragment");
    let marker = attempt["item_id"].as_str().unwrap();
    assert_eq!(attempt["step"], 1);
    model.emit.send(()).unwrap();
    assert!((0..24).any(|_| {
        let event = stream
            .next_event()
            .unwrap()
            .expect("tool fragment transition");
        assert!(live_put_item(&event).as_ref().is_none_or(|item| item["kind"] != "model_tool_evidence"));
        event.kind == "live_remove"
            && event.data["item_ids"]
                .as_array()
                .is_some_and(|keys| keys.iter().any(|key| key == marker))
    }));
    let opening = engine.opening(&owner, &session);
    let mut attached = engine.subscribe(&owner, &session, &opening["observation_cursor"]);
    assert_eq!(attached.frame("live_snapshot").data["items"], json!([]));
    drop(attached);

    model.delta.send(TOOL_IDENTITY_FRAGMENT.to_vec()).unwrap();
    let preview = (0..24)
        .find_map(|_| {
            let event = stream.next_event().unwrap().expect("live tool call");
            let item = live_put_item(&event);
            (event.kind == "live" && item.as_ref().is_some_and(|item| item["kind"] == "tool_call"))
                .then(|| event.with_item(item.clone().unwrap()).data)
        })
        .expect("the tool call is observable before the model finishes");
    assert_eq!(preview["run_id"], attempt["run_id"]);
    assert_eq!(preview["step"], 1);
    assert_eq!(preview["call_id"], "fixture-call");
    assert_eq!(preview["name"], "Read");
    assert_eq!(preview["title"], "Read File");
    assert_eq!(preview["index"], 0);
    assert_eq!(preview["arguments"], "{");

    let mut expected = String::from("{");
    let count = 128;
    let kind = "response.function_call_arguments.delta";
    let tiny_delta = json!({"type": kind, "item_id": "fixture-item", "output_index": 0, "delta": "字"});
    let burst = format!("event: {kind}\ndata: {tiny_delta}\n\n").repeat(count);
    model.delta.send(burst.into_bytes()).unwrap();
    expected.push_str(&"字".repeat(count));
    // The frames are incremental: fold the appends locally, the way the SDK applier does.
    let mut folded = String::from("{");
    let received = (0..(count + 24)).any(|_| {
        let event = stream.next_event().unwrap().expect("tool arguments during the burst");
        let Some(append) = live_append(&event) else { return false; };
        if append["key"].as_str() != preview["item_id"].as_str() { return false; }
        assert_eq!(append["field"], "arguments");
        assert_eq!(append["offset"].as_u64(), Some(folded.chars().count() as u64), "appends chain by code-point offset");
        folded.push_str(append["text"].as_str().unwrap());
        assert!(expected.starts_with(&folded), "tool preview preserves the ordered prefix");
        folded == expected
    });
    assert!(received, "the entire argument burst arrives before model completion");

    let first = "\"path\":\"你好";
    let large = "x".repeat(40 * 1024);
    // Leave two bytes in the preview, so the next three-byte character does not fit.
    let last = "y".repeat(64 * 1024 - expected.len() - first.len() - large.len() - 2);
    let overflow = format!("{last}界after-boundary");
    for (fragment, visible) in [(first, first), (&large, &large), (&overflow, &last)] {
        let kind = "response.function_call_arguments.delta";
        let data = json!({"type": kind, "item_id": "fixture-item", "output_index": 0, "delta": fragment});
        model.delta.send(format!("event: {kind}\ndata: {data}\n\n").into_bytes()).unwrap();
        expected.push_str(visible);
        let updated = (0..24)
            .find_map(|_| {
                let event = stream.next_event().expect("tool arguments before model completion")
                    .expect("the observer remains connected");
                live_append(&event).filter(|append| append["key"].as_str() == preview["item_id"].as_str())
            })
            .expect("tool arguments are updated before the model finishes");
        assert_eq!(updated["text"].as_str(), Some(visible), "the frame carries exactly the new fragment");
    }

    let opening = engine.opening(&owner, &session);
    let mut attached = engine.subscribe(&owner, &session, &opening["observation_cursor"]);
    let snapshot = attached.frame("live_snapshot");
    let item = snapshot.data["items"].as_array().unwrap().iter()
        .find(|item| item["item_id"] == preview["item_id"]).unwrap();
    assert_eq!(item["arguments"].as_str(), Some(expected.as_str()));
    assert_eq!(item["title"], preview["title"]);
    assert!(opening["items"].as_array().unwrap().iter().all(|entry| entry["kind"] != "model.call.tool_call"));
    drop(attached);

    let run_id = attempt["run_id"].as_str().unwrap();
    let mut stop = engine.request(
        "POST",
        "/sessions/stop",
        Some(&owner),
        None,
        json!({"session_id": session, "run_id": run_id}),
    );
    assert_eq!(stop.status, 200);
    let mut receipt = String::new();
    stop.socket.read_to_string(&mut receipt).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&receipt).unwrap(),
        json!({"status": "accepted", "run_id": run_id})
    );
    model.finish.send(ModelFinish::Cancelled).unwrap();
    model.worker.join().unwrap();
    let mut terminal_seen = false;
    let mut preview_retired = false;
    let preview_key = preview["item_id"].as_str().unwrap();
    for _ in 0..24 {
        let event = stream.next_event().expect("terminal observation and tool preview retirement")
            .expect("the observer remains connected after stop");
        assert!(!event.data.to_string().contains("internal:model-tool-evidence:"));
        assert!(event.data["kind"] != "tool_call");
        if let Some(items) = event.data["upsert_items"].as_array() {
            assert!(items.iter().all(|item| item["kind"] != "model.call.tool_call"));
            terminal_seen |= items.iter().any(|item| {
                item["kind"] == "run"
                    && item["run_id"] == attempt["run_id"]
                    && item["stop_reason"]["kind"] == "user_stopped"
            });
        }
        if event.kind == "live_remove"
            && event.data["item_ids"].as_array().is_some_and(|ids| ids.iter().any(|id| id == preview_key))
        {
            preview_retired = true;
        }
        if terminal_seen && preview_retired {
            break;
        }
    }
    assert!(terminal_seen && preview_retired);

    let mut after = engine.request(
        "POST",
        "/v1/journal",
        Some(&owner),
        None,
        json!({"session_id": session, "agent_id": "m"}),
    );
    assert_eq!(after.status, 200);
    let mut body = String::new();
    after.socket.read_to_string(&mut body).unwrap();
    let journal: Value = serde_json::from_str(&body).unwrap();
    let rows = journal["items"].as_array().expect("journal rows");
    let call = rows
        .iter()
        .find(|row| row["type"] == "model.call")
        .expect("durable interrupted model call");
    assert_eq!(call["run_id"], attempt["run_id"]);
    assert_eq!(call["step"], 1);
    assert_eq!(call["payload"]["outcome"], "interrupted");
    assert_eq!(call["payload"]["stopped_by"], "user");
    assert!(
        call["payload"]["message"]["tool_calls"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
    assert!(rows.iter().any(|row| row["type"] == "run.ended"
        && row["run_id"] == attempt["run_id"]
        && row["payload"]["stop_reason"]["kind"] == "user_stopped"));
}

fn send_to_model(engine: &Engine, owner: &str, session: &str, model: SocketAddr) {
    let response = engine.request(
        "POST",
        "/sessions/inputs/submit",
        Some(owner),
        None,
        json!({
            "session_id":session,"request_id":"gated-input","input":{"kind":"message","text":"fixture"},
            "config":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture"}},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("http://{model}/v1"),"timeout_s":20,"max_retries":0}],
                "permission":{"preset":"workspace_default"},
            },
        }),
    );
    assert_eq!(response.status, 200);
}

const TEXT_FRAGMENT: &[u8] = b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"fixture progress\"}\n\n";
const TOOL_FRAGMENT: &[u8] = b"event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"{\"}\n\n";
const TOOL_IDENTITY_FRAGMENT: &[u8] = b"event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"id\":\"fixture-item\",\"call_id\":\"fixture-call\",\"name\":\"Read\",\"arguments\":\"\"}}\n\n";

enum ModelFinish {
    Complete,
    Cancelled,
}

struct GatedModel {
    address: SocketAddr,
    emit: mpsc::Sender<()>,
    delta: mpsc::Sender<Vec<u8>>,
    finish: mpsc::Sender<ModelFinish>,
    worker: std::thread::JoinHandle<()>,
}

impl GatedModel {
    fn start(fragment: &'static [u8]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let (emit, first) = mpsc::channel();
        let (delta, extra) = mpsc::channel::<Vec<u8>>();
        let (finish, last) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            let socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            && std::time::Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(_) => panic!("the model fixture did not receive a request"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket.set_read_timeout(Some(IO_BUDGET)).unwrap();
            socket.set_write_timeout(Some(IO_BUDGET)).unwrap();
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert!(line.starts_with("POST /v1/responses HTTP/1.1"));
            let mut content_length = None;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = Some(value.trim().parse::<u64>().unwrap());
                }
            }
            let content_length = content_length.expect("bounded model request length");
            assert!(content_length < 1024 * 1024);
            io::copy(&mut reader.by_ref().take(content_length), &mut io::sink()).unwrap();
            let mut socket = reader.into_inner();
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").unwrap();
            first
                .recv_timeout(IO_BUDGET)
                .expect("start the first model fragment");
            model_chunk(&mut socket, fragment);
            let deadline = std::time::Instant::now() + IO_BUDGET;
            let finish = loop {
                if let Ok(finish) = last.try_recv() {
                    break finish;
                }
                match extra.recv_timeout(Duration::from_millis(10)) {
                    Ok(fragment) => model_chunk(&mut socket, &fragment),
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        assert!(std::time::Instant::now() < deadline, "settle the open model stream");
                    }
                }
            };
            match finish {
                ModelFinish::Complete => {
                    model_chunk(&mut socket, b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n");
                    socket.write_all(b"0\r\n\r\n").unwrap();
                }
                ModelFinish::Cancelled => {
                    assert_eq!(socket.read(&mut [0]).unwrap(), 0);
                }
            }
        });
        Self {
            address,
            emit,
            delta,
            finish,
            worker,
        }
    }
}

fn model_chunk(socket: &mut TcpStream, bytes: &[u8]) {
    write!(socket, "{:x}\r\n", bytes.len()).unwrap();
    socket.write_all(bytes).unwrap();
    socket.write_all(b"\r\n").unwrap();
}
