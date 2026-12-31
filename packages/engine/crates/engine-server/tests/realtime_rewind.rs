// @scenario rewind-to-seq@84f1afe69e83cf7d
// @scenario sse-reconnect@66d20672505e5f1d
// @proves SK-09 RW-01 RW-03 SV-03 SV-13 MB-06
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    collections::BTreeMap,
    process::Stdio,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, Response, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(25);
const PRODUCT: &str = "realtime-rewind-fixture";
const MAIN: &str = "m";

struct Engine {
    root: tempfile::TempDir,
    child: Child,
    url: String,
    client: Client,
    token: String,
}

impl Engine {
    async fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("fixture.json");
        std::fs::write(&config, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM},
            "components":{"store":{"type":"sqlite","config":{"path":root.path().join("fixture.db")}},
                "message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment())
            .current_dir(root.path())
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut announcement = String::new();
        timeout(
            WAIT,
            BufReader::new(child.stdout.take().unwrap()).read_line(&mut announcement),
        )
        .await
        .unwrap()
        .unwrap();
        let url = announcement
            .trim()
            .strip_prefix("Engine started: http://")
            .unwrap();
        let address: std::net::SocketAddr = url.parse().unwrap();
        assert!(address.ip().is_loopback());
        let url = format!("http://{address}");
        let client = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(WAIT).build().unwrap();
        let registered: Value = client
            .post(format!("{url}/v1/products"))
            .json(&json!({"product_id":PRODUCT,"name":"Realtime rewind fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(registered["product_id"], PRODUCT);
        let key =
            RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap()).unwrap();
        let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            json!({
                "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
                "product_auth_version":"1","product_key_version":"1",
            })
            .to_string(),
        );
        let signed = format!("{header}.{claims}");
        let signature = SigningKey::<Sha256>::new(key).sign(signed.as_bytes());
        let token = format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()));
        Self {
            root,
            child,
            url,
            client,
            token,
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
        let value: Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{path}: {}", value["error"]);
        value
    }

    async fn session(&self) -> String {
        self.post(
            "/sessions/create",
            json!({"request_id":"create","main_agent_id":MAIN}),
        )
        .await["session_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn send(&self, session: &str, id: &str, model: &TcpListener) {
        let receipt = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":id,
            "input":{"kind":"message","text":"synthetic prompt"},
            "config":{
                "agent":{"name":MAIN,"model_policy":{"model_id":"fixture"},"tools":["WaitMailbox"]},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("http://{}/v1",model.local_addr().unwrap()),"timeout_s":60,"max_retries":0}],
                "permission":{"preset":"workspace_default"},
            },
        })).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":id}));
    }

    async fn opening(&self, session: &str) -> Value {
        self.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":MAIN})).await
    }

    async fn stream(&self, session: &str, cursor: &str) -> Sse {
        let request = self.client
            .post(format!("{}/sessions/updates/subscribe", self.url))
            .bearer_auth(&self.token)
            .json(&json!({"session_id":session,"agent_id":MAIN,"observation_cursor":cursor}));
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        Sse {
            response,
            buffer: Vec::new(),
            last_frame: None,
        }
    }

    fn database(&self) -> Connection {
        let db = Connection::open_with_flags(
            self.root.path().join("fixture.db"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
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
            timeout(WAIT, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

struct Sse {
    response: Response,
    buffer: Vec<u8>,
    last_frame: Option<(String, Option<String>)>,
}

/// The put entry of a `live` frame, when the frame is one.
fn live_put_item(event: &Event) -> Option<serde_json::Value> {
    (event.kind == "live")
        .then(|| event.body["op"]["put"]["item"].clone())
        .filter(|item| item.is_object())
}

#[derive(Debug)]
struct Event {
    kind: String,
    id: Option<String>,
    body: Value,
}

impl Sse {
    async fn next(&mut self, description: &str) -> Option<Event> {
        loop {
            if let Some(end) = self.buffer.windows(2).position(|window| window == b"\n\n") {
                let frame: Vec<u8> = self.buffer.drain(..end + 2).collect();
                let text = std::str::from_utf8(&frame).unwrap();
                let field = |prefix| text.lines().find_map(|line| line.strip_prefix(prefix));
                if let Some(kind) = field("event: ") {
                    let kind = kind.to_owned();
                    let id = field("id: ").map(str::to_owned);
                    self.last_frame = Some((kind.clone(), id.clone()));
                    return Some(Event {
                        kind,
                        id,
                        body: serde_json::from_str(field("data: ").unwrap()).unwrap(),
                    });
                }
                continue;
            }
            let Some(chunk) = self.response.chunk().await.unwrap_or_else(|error| {
                panic!("SSE read failed before {description} after {:?}: {error:?}", self.last_frame)
            }) else {
                assert!(
                    self.buffer.is_empty(),
                    "SSE ended at a complete frame boundary"
                );
                return None;
            };
            self.buffer.extend_from_slice(&chunk);
            assert!(self.buffer.len() <= 16 * 1024 * 1024);
        }
    }

    async fn until(&mut self, description: &str, mut matches: impl FnMut(&Event) -> bool) -> Event {
        timeout(WAIT, async {
            loop {
                let event = self
                    .next(description)
                    .await
                    .unwrap_or_else(|| panic!("stream closed before {description} after {:?}", self.last_frame));
                if matches(&event) {
                    return event;
                }
                assert_ne!(
                    event.kind, "closed",
                    "stream closed before {description}: {event:?}"
                );
            }
        })
        .await
        .unwrap_or_else(|_| panic!("stream timed out before {description} after {:?}", self.last_frame))
    }

    async fn ready(&mut self) -> Event {
        let hello = self.next("initial live snapshot").await.unwrap();
        assert_eq!(hello.kind, "live_snapshot");
        assert!(hello.id.is_none());
        hello
    }

    async fn reset(&mut self) {
        timeout(WAIT, async {
            let event = loop {
                let event = self.next("history reset").await.unwrap();
                if event.kind == "reset" {
                    break event;
                }
                assert!(matches!(event.kind.as_str(), "live_snapshot" | "live" | "live_remove" | "update"));
            };
            assert_eq!(event.body, json!({"reason":"history_changed"}));
            assert!(event.id.is_none());
            assert!(self.next("history reset EOF").await.is_none());
        }).await.expect("rewind invalidates the observation and closes the stream");
    }
}

struct ModelTurn(TcpStream);

impl ModelTurn {
    async fn accept(listener: &TcpListener) -> Self {
        timeout(WAIT, async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(line.trim_end(), "POST /v1/responses HTTP/1.1");
            let mut length = None;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" { break; }
                let (key, value) = line.split_once(':').unwrap();
                if key.eq_ignore_ascii_case("content-length") { length = Some(value.trim().parse::<usize>().unwrap()); }
            }
            let length = length.unwrap();
            assert!(length <= 512 * 1024);
            reader.read_exact(&mut vec![0; length]).await.unwrap();
            let mut stream = reader.into_inner();
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
            Self(stream)
        }).await.expect("model request reaches the loopback fixture")
    }

    async fn event(&mut self, kind: &str, mut value: Value) {
        value["type"] = json!(kind);
        let event = format!("event: {kind}\ndata: {value}\n\n");
        let frame = format!("{:x}\r\n{event}\r\n", event.len());
        self.0.write_all(frame.as_bytes()).await.unwrap();
    }

    async fn text(&mut self, text: &str) {
        self.event("response.output_text.delta", json!({"delta":text}))
            .await;
    }

    async fn finish(mut self) {
        self.event(
            "response.completed",
            json!({"response":{"status":"completed"}}),
        )
        .await;
        self.0.write_all(b"0\r\n\r\n").await.unwrap();
    }
}

fn terminal(event: &Event) -> Option<&Value> {
    (event.kind == "update").then_some(())?;
    event.body["upsert_items"]
        .as_array()?
        .iter()
        .find(|item| item["kind"] == "run" && item["outcome"] == "completed")
}

#[tokio::test]
async fn signed_rewind_closes_old_sse_and_reopens_at_the_rebuilt_history() {
    let engine = Engine::start().await;
    let session = engine.session().await;
    let model = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let opening = engine.opening(&session).await;
    let mut stream = engine.stream(&session, opening["observation_cursor"].as_str().unwrap()).await;
    stream.ready().await;

    let mut completed = Vec::new();
    for (id, text) in [
        ("retained", "Retained first answer"),
        ("rewound", "Removed second answer"),
    ] {
        engine.send(&session, id, &model).await;
        let mut turn = ModelTurn::accept(&model).await;
        turn.text(text).await;
        turn.finish().await;
        completed.push(
            stream
                .until("durable terminal run", |event| terminal(event).is_some())
                .await,
        );
    }
    let retained = terminal(&completed[0]).unwrap();
    let discarded = terminal(&completed[1]).unwrap();
    let retained_id = retained["run_id"].as_str().unwrap();
    let discarded_id = discarded["run_id"].as_str().unwrap();
    assert_ne!(retained_id, discarded_id);
    // A run card offers the boundary *before* that run, so use the second card.
    let boundary = discarded["rewind_to_seq"].as_i64().unwrap();
    let checkpoint = discarded["rewind_checkpoint_id"].as_str().unwrap();
    assert!(boundary > 0);
    assert_eq!(retained["rev"], boundary);
    let old_revision = completed[1].body["snapshot"]["agents"][0]["rev"].as_i64().unwrap();
    let old_cursor = completed[1].id.as_deref().unwrap();
    let rewound = engine
        .post(
            "/sessions/rewind",
            json!({
                "session_id":session,"request_id":"go-back","checkpoint_id":checkpoint,
            }),
        )
        .await;
    assert_eq!(rewound, json!({"session_id":session,"request_id":"go-back","status":"rewound"}));
    let (marker_seq, marker): (i64, String) = engine.database().query_row(
        "SELECT seq, content FROM journal WHERE session_id = ?1 AND type = 'session.rewound'",
        [&session],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert!(marker_seq > discarded["rev"].as_i64().unwrap());
    let marker: Value = serde_json::from_str(&marker).unwrap();
    assert_eq!(marker["checkpoint_id"], checkpoint);
    assert_eq!(marker["to_seq"], boundary);
    stream.reset().await;

    let mut stale = engine.stream(&session, old_cursor).await;
    stale.reset().await;

    let history = engine.opening(&session).await;
    let revision = history["snapshot"]["agents"][0]["rev"].as_i64().unwrap();
    assert!(revision > old_revision);
    let items = history["items"].as_array().unwrap();
    let ids: Vec<_> = items.iter().filter(|item| item["kind"] == "run")
        .map(|item| item["run_id"].as_str().unwrap()).collect();
    assert_eq!(ids, [retained_id]);
    assert!(items.iter().any(|item| item["kind"] == "assistant_message" && item["text"] == "Retained first answer"));
    let reset: i64 = engine.database().query_row(
        "SELECT timeline_reset_rev FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
        params![session, MAIN],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(reset, revision);
    let mut recovered = engine.stream(&session, history["observation_cursor"].as_str().unwrap()).await;
    assert_eq!(recovered.ready().await.body["items"], json!([]));
    assert!(!history.to_string().contains(discarded_id));
    drop(recovered);
    engine.shutdown().await;
}

#[tokio::test]
async fn signed_sse_delivers_committed_model_text_before_removing_only_that_steps_items() {
    let engine = Engine::start().await;
    let session = engine.session().await;
    let model = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let opening = engine.opening(&session).await;
    let mut stream = engine.stream(&session, opening["observation_cursor"].as_str().unwrap()).await;
    stream.ready().await;
    engine.send(&session, "step-order", &model).await;
    let mut first = ModelTurn::accept(&model).await;
    first.text("Visible first model step").await;
    let initial = stream.until("step one's live text", |event| {
        event.kind == "live" && event.body["op"]["put"]["item"]["kind"] == "assistant_text"
    }).await;
    let item = &initial.body["op"]["put"]["item"];
    assert_eq!(item["step"], 1);
    let run = item["run_id"].as_str().unwrap().to_owned();
    let key = item["item_id"].as_str().unwrap().to_owned();
    let mut active = BTreeMap::from([(key.clone(), 1i64)]);

    first.event("response.output_item.done", json!({"output_index":0,"item":{
        "type":"function_call","call_id":"wait-fixture","name":"WaitMailbox","arguments":"{\"timeout_ms\":5000}",
    }})).await;
    first.finish().await;
    // Accepted request two proves the first step closed and keeps the same Run open.
    let mut second = ModelTurn::accept(&model).await;
    second.text("Independent second step").await;
    let mut confirmed = false;
    let mut next_key = None;
    let removed = stream
        .until("removal of the first model step", |event| {
            if event.kind == "update"
                && event.body["upsert_items"].as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item["kind"] == "assistant_message"
                            && item["run_id"] == run
                            && item["step"] == 1
                            && item["text"] == "Visible first model step"
                    })
                })
            {
                assert!(event.id.is_some());
                confirmed = true;
            }
            if event.kind == "live" {
                if let Some(item) = live_put_item(&event) {
                    assert_eq!(item["run_id"], run);
                    let key = item["item_id"].as_str().unwrap().to_owned();
                    let step = item["step"].as_i64().unwrap();
                    if step == 2 && item["kind"] == "assistant_text" {
                        next_key = Some(key.clone());
                    }
                    active.insert(key, step);
                }
            }
            event.kind == "live_remove"
                && event.body["item_ids"].as_array().unwrap().iter().any(|value| value == &key)
        })
        .await;
    assert!(confirmed, "committed text arrives before removing the matching preview");
    assert!(removed.id.is_none());
    let keys = removed.body["item_ids"].as_array().unwrap();
    assert!(
        keys.iter()
            .all(|key| active.get(key.as_str().unwrap()) == Some(&1))
    );
    assert_eq!(keys.iter().filter(|value| *value == &key).count(), 1);
    assert!(
        engine
            .database()
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM journal WHERE session_id = ?1 AND agent_id = ?2
         AND run_id = ?3 AND step = 1 AND type = 'step.ended')",
                params![session, MAIN, run],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    );

    let next_key = match next_key {
        Some(key) => key,
        None => stream
            .until("same Run's second-step text", |event| {
                event.kind == "live"
                    && event.body["op"]["put"]["item"]["run_id"] == run
                    && event.body["op"]["put"]["item"]["step"] == 2
                    && event.body["op"]["put"]["item"]["kind"] == "assistant_text"
            })
            .await
            .body["op"]["put"]["item"]["item_id"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    let opening = engine.opening(&session).await;
    let mut attached = engine.stream(&session, opening["observation_cursor"].as_str().unwrap()).await;
    let current = attached.ready().await;
    let previews = current.body["items"].as_array().unwrap();
    let next = previews.iter().find(|item| item["item_id"] == next_key).unwrap();
    assert_eq!(next["run_id"], run);
    assert_eq!(next["step"], 2);
    assert!(previews.iter().all(|item| item["item_id"] != key));
    second.finish().await;
    stream
        .until("terminal update after the two model calls", |event| {
            terminal(event).is_some()
        })
        .await;
    drop((stream, attached));
    engine.shutdown().await;
}
