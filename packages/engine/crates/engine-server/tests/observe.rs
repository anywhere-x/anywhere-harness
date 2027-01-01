// @proves SK-09 SK-12 SV-01 SV-02 SV-14 M-06
// @scenario context-usage-baseline@32c17aabcf3497ce
// @scenario context-response-budget@d501143a7f771982
// @scenario context-request-meter@62a06b23ac9224f8
// @scenario context-distribution@b1d6ad87ead99b7c
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;
#[path = "observe/tool_source_manifest.rs"]
mod tool_source_manifest;
#[path = "observe/input_receipt.rs"]
mod input_receipt;

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    num::NonZeroU16,
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_core::{AssistantMessage, Message};
use anywhere_engine_runtime::message_codec::encode_message;
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, NewSession,
        PreparedUserMessage, ProductSource, ProductStore, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunIntakeStore, RunRowKind, ScheduledAdmissionStore, SessionAdmission,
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

const OWNER: &str = "fixture-product";
const OTHER: &str = "fixture-other-product";
const SECRET: &str = "synthetic-config-value-only-for-fixture";
const HTTP_BUDGET: Duration = Duration::from_secs(5);

struct FixtureEngine {
    child: Child,
    address: SocketAddr,
}

impl FixtureEngine {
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
            .stderr(Stdio::piped())
            .spawn()
            .expect("start isolated engine");
        let mut fixture = Self {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
        };
        let (sender, receiver) = mpsc::sync_channel(1);
        let stdout = fixture.child.stdout.take().unwrap();
        std::thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
            let _ = sender.send(result);
        });
        let announcement = receiver
            .recv_timeout(Duration::from_secs(20))
            .unwrap()
            .unwrap();
        fixture.address = announcement
            .trim_end()
            .strip_prefix("Engine started: http://")
            .expect("engine listener announcement")
            .parse()
            .unwrap();
        assert!(fixture.address.ip().is_loopback());
        fixture
    }

    fn post(&self, path: &str, jwt: Option<&str>, body: Value) -> (u16, Value) {
        let mut tcp = TcpStream::connect_timeout(&self.address, HTTP_BUDGET).unwrap();
        tcp.set_read_timeout(Some(HTTP_BUDGET)).unwrap();
        tcp.set_write_timeout(Some(HTTP_BUDGET)).unwrap();
        let body = serde_json::to_vec(&body).unwrap();
        // An authorization failure can reply without consuming the body.
        // Send this small fixture request together, and finish at the HTTP
        // message boundary even if the peer closes immediately afterwards.
        let mut request = Vec::new();
        write!(request, "POST {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n", self.address, body.len()).unwrap();
        if let Some(jwt) = jwt {
            write!(request, "Authorization: Bearer {jwt}\r\n").unwrap();
        }
        request.extend_from_slice(b"\r\n");
        request.extend_from_slice(&body);
        tcp.write_all(&request).unwrap();
        let mut reader = BufReader::new(tcp);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert!(reader.read_line(&mut headers).unwrap() > 0, "incomplete HTTP headers");
        }
        let length = headers.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
        }).expect("JSON response length");
        let mut body = vec![0; length];
        reader.read_exact(&mut body).expect("complete HTTP JSON body");
        let body = std::str::from_utf8(&body).unwrap();
        assert!(!headers.contains(SECRET) && !body.contains(SECRET));
        assert!(headers.contains("application/json"));
        assert!(headers.contains("cache-control: no-store"));
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, serde_json::from_str(body).unwrap())
    }

    fn ok(&self, path: &str, jwt: &str, body: Value) -> Value {
        let (status, reply) = self.post(path, Some(jwt), body);
        assert_eq!(status, 200, "{path}: {reply}");
        reply
    }
}

impl Drop for FixtureEngine {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn jwt(key: &SigningKey<Sha256>, product_id: &str) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss":product_id, "aud":"anywhere-engine", "iat":now,
            "exp":now+180, "product_auth_version":"1", "product_key_version":"1",
        })
        .to_string(),
    );
    let payload = format!("{head}.{claims}");
    let signature = key.sign(payload.as_bytes());
    format!("{payload}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

fn row(kind: RunRowKind, source_key: &str, body: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: body.as_object().unwrap().clone(),
    }
}

async fn seed_run(
    store: &SqliteProvider,
    protocol: &str,
    base_url: &str,
    attachment_input_types: Option<&[&str]>,
    usage: Value,
) -> (String, u64) {
    let source = ProductSource {
        product_id: OWNER,
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let metadata = json!({"label":"fixture"});
    let (request_id, background) = if attachment_input_types.is_some() {
        (
            "attachment-preview",
            CreationBackground::new(vec![json!({
                "role":"user", "content":"Fixture image references",
                "attachments":[
                    {"device_id":"fixture-device", "path":"fixture/image.png", "filename":"image.png",
                     "mime_type":"image/png", "size":10, "tokens_estimated":500000},
                    {"device_id":"fixture-device", "path":"fixture/image.jpeg", "filename":"image.jpeg",
                     "mime_type":"image/jpeg", "size":10, "tokens_estimated":600000},
                ],
            })])
            .unwrap(),
        )
    } else {
        (protocol, CreationBackground::default())
    };
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: source,
                request_id,
                main_agent_id: "m",
                metadata: metadata.as_object(),
            },
            background,
        )
        .await
        .unwrap()
    else {
        panic!("fresh fixture")
    };
    let mut config = json!({
        "system_prompt":"Fixture system prompt",
        "context":{"window":1000000,"trigger_ratio":0.8},
        "tools":["WaitMailbox", "ListSubagents"],
        "model": {
            "id":"fixture-id", "name":"fixture-model", "provider":protocol,
            "base_url":base_url, "api_key":{"$secret":{"kid":"test","nonce":"test","ct":SECRET}},
            "temperature":0.25, "max_tokens":2048,
            "extra_headers":{"Authorization":SECRET},
            "extra_body":{"top_p":0.75,"unrecognized":SECRET,"client_secret":SECRET},
        },
    });
    if let Some(input_types) = attachment_input_types {
        config["model"]["input_types"] = json!(input_types);
    }
    store
        .submit_pending_message(PreparedUserMessage {
            product: source,
            session_id: &session,
            agent_id: "m",
            request_id: "first-input",
            body: "字".repeat(3000).as_str(),
            title: Some("Fixture run"),
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
    let revision = finish_seeded_run(store, &session, "fixture-run", "fixture reply", usage).await;
    (session, revision)
}

async fn finish_seeded_run(
    store: &SqliteProvider,
    session: &str,
    run_id: &str,
    reply: &str,
    usage: Value,
) -> u64 {
    let lease = store
        .acquire_lease(session, "m", "fixture")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = store
        .open_run(session, "m", run_id, &lease)
        .await
        .unwrap()
        .unwrap();
    let mut message = encode_message(&Message::Assistant(AssistantMessage {
        content: reply.into(),
        ..AssistantMessage::default()
    }))
    .unwrap();
    message["continuation"] = json!({"encrypted_content":SECRET});
    message["unknown"] = json!(SECRET);
    let batch = [
        row(RunRowKind::StepStarted, &format!("{run_id}:step"), json!({})),
        row(
            RunRowKind::ModelCall,
            &format!("{run_id}:model"),
            json!({
                "outcome":"completed","attempts":1,"retries":[],"message":message,"usage":usage,
            }),
        ),
        row(
            RunRowKind::StepEnded,
            &format!("{run_id}:step-end"),
            json!({"outcome":"completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            &format!("{run_id}:terminal"),
            json!({
                "outcome":"completed","stop_reason":{"kind":"model_completed","text":"Complete"},
            }),
        ),
    ];
    let mut expected = opened.snapshot.version;
    for rows in [&batch[..2], &batch[2..]] {
        let RunCommitOutcome::Committed { version, .. } = store
            .commit_run(RunCommit {
                product_id: OWNER,
                session_id: session,
                agent_id: "m",
                run_id,
                lease: &lease,
                expected,
                rows,
            })
            .await
            .unwrap()
        else {
            panic!("fresh run commit")
        };
        expected = version;
    }
    expected.revision
}

#[tokio::test]
async fn input_receipt_reads_committed_acceptance_without_loading_history() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&directory.path().join("engine.db"), NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let pem = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &pem).await.unwrap();
    store.product_put(OTHER, "foreign", &pem).await.unwrap();
    let signer = SigningKey::new(key);
    let bearer = jwt(&signer, OWNER);
    let foreign = jwt(&signer, OTHER);
    let (session, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let server = FixtureEngine::start(directory.path());
    let route = "/sessions/inputs/read";
    let read = |id| json!({"session_id":session,"request_id":id});
    assert_eq!(server.ok(route, &bearer, read("first-input")),
        json!({"request_id":"first-input","status":"read"}));
    assert_eq!(server.ok(route, &bearer, read("missing")),
        json!({"request_id":"missing","status":"unknown"}));
    assert_eq!(server.post(route, Some(&foreign), read("first-input")).0, 400);
    let (status, error) = server.post(route, Some(&bearer), read(" "));
    assert_eq!((status, error["error"].as_str()), (400, Some("INVALID_ARGUMENT")));
}

// @scenario timeline-history-pages@7d76eea8b2a6cdb9
#[tokio::test]
async fn session_timeline_reads_a_complete_run_with_the_same_public_items() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&directory.path().join("engine.db"), NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    store.product_put(OTHER, "foreign fixture", &public_key).await.unwrap();
    let signer = SigningKey::new(key);
    let bearer = jwt(&signer, OWNER);
    let foreign = jwt(&signer, OTHER);
    let (session, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let server = FixtureEngine::start(directory.path());
    let route = "/sessions/timeline/read";
    let detail_request = json!({"session_id": session, "run_id": "fixture-run"});
    let detail = server.ok(route, &bearer, detail_request.clone());
    let opening = server.ok(route, &bearer, json!({"session_id": session, "limit": 1, "expand_recent": 1}));
    let explicit_main = server.ok(route, &bearer, json!({
        "session_id": session, "agent_id": opening["snapshot"]["main_agent_id"],
        "limit": 1, "expand_recent": 1,
    }));
    assert_eq!(opening, explicit_main);
    assert!(opening["observation_cursor"].as_str().is_some_and(|cursor| !cursor.is_empty()));
    let (status, error) = server.post("/sessions/updates/subscribe", Some(&bearer), json!({
        "observation_cursor": opening["observation_cursor"],
    }));
    assert_eq!((status, error["error"].as_str()), (400, Some("INVALID_ARGUMENT")));
    assert_eq!(opening["complete_run_ids"], json!(["fixture-run"]));
    assert_eq!(opening["before"], Value::Null);
    let public = opening["items"].as_array().unwrap();
    let run = public.iter().find(|item| item["kind"] == "run").unwrap();
    let items: Vec<_> = public.iter().filter(|item| item["run_id"] == "fixture-run" && item["kind"] != "run").collect();
    assert!(!items.is_empty());
    assert_eq!(detail, json!({"run": run, "items": items}));

    let (status, error) = server.post(route, Some(&bearer), json!({"session_id": session, "run_id":"missing"}));
    assert_eq!(status, 400);
    assert_eq!(error["error"], "RUN_NOT_FOUND");
    let (status, error) = server.post(route, Some(&foreign), detail_request);
    assert_eq!(status, 400);
    assert_eq!(error["error"], "AGENT_NOT_FOUND");
    for malformed in [
        json!({}),
        json!({"session_id": session, "run_id":"fixture-run", "limit":20}),
        json!({"session_id": session, "run_id":"fixture-run", "before":"2:0"}),
        json!({"session_id": session, "run_id":null}),
        json!({"session_id": session, "limit":null}),
        json!({"session_id": session, "expand_recent":101}),
        json!({"session_id": session, "expand_recent":null}),
        json!({"session_id": session, "expand_recent":1, "before":"older"}),
        json!({"session_id": session, "expand_recent":1, "run_id":"fixture-run"}),
    ] {
        let (status, error) = server.post(route, Some(&bearer), malformed);
        assert_eq!(status, 400);
        assert_eq!(error["error"], "INVALID_ARGUMENT");
    }
}

#[tokio::test]
// @scenario p1-agent-observation@8418366e218f1bbe
async fn session_observation_keeps_history_and_resume_positions_per_agent() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let other_key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let other_public_key = other_key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OTHER, "other fixture", &other_public_key).await.unwrap();
    let other_bearer = jwt(&SigningKey::new(other_key), OTHER);
    let (session, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let rewind_run = "main-rewind-run";
    store.submit_pending_message(PreparedUserMessage {
        product: ProductSource {
            product_id: OWNER,
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        },
        session_id: &session,
        agent_id: "m",
        request_id: "main-rewind-input",
        body: "Run that can be rewound",
        title: None,
        config: json!({
            "agent": {"model_policy": {"model_id": "active"}, "tools": []},
            "models": [{"id": "active", "name": "fixture-model", "provider": "openai-responses",
                        "base_url": "http://fixture.invalid", "context_window_tokens": 32000}],
        }).as_object().unwrap(),
        metadata: None,
    }).await.unwrap();
    finish_seeded_run(&store, &session, rewind_run, "Temporary reply", Value::Null).await;

    let db = rusqlite::Connection::open(&path).unwrap();
    for (agent, seq) in [("left", 100), ("right", 110)] {
        db.execute(
            "INSERT INTO view_agent
                 (product_id, session_id, agent_id, parent_agent_id, definition_name, creation_state,
                  status, last_title, folded_through, rev, agent_rev, inbox_rev)
             VALUES (?1, ?2, ?3, 'm', 'reader', 'created', 'idle', ?3, ?4, ?4, ?4, 0)",
            rusqlite::params![OWNER, session, agent, seq + 1],
        ).unwrap();
        let older = format!("{agent}-older");
        db.execute(
            "INSERT INTO view_timeline
                 (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, payload)
             VALUES (?1, ?2, ?3, ?4, 0, ?5, ?4, ?4, ?5, 'run', ?6)",
            rusqlite::params![OWNER, session, agent, seq - 1, older, json!({"outcome":"completed"}).to_string()],
        ).unwrap();
        for (position, item, kind) in [(seq, agent.to_owned(), "run"), (seq + 1, format!("{agent}-answer"), "model.call.content")] {
            db.execute(
                "INSERT INTO view_timeline
                     (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, payload)
                 VALUES (?1, ?2, ?3, ?4, 0, ?5, ?4, ?4, ?3, ?6, ?7)",
                rusqlite::params![OWNER, session, agent, position, item, kind, json!({"title":agent,"content":item}).to_string()],
            ).unwrap();
        }
    }
    db.execute(
        "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, definition_name,
            creation_state, status, metadata, folded_through, rev, agent_rev, inbox_rev)
         SELECT ?1, session_id, agent_id, parent_agent_id, definition_name,
            'created', 'idle', '{\"label\":\"other fixture\"}', folded_through, rev, agent_rev, 0
         FROM view_agent WHERE product_id = ?2 AND session_id = ?3",
        rusqlite::params![OTHER, OWNER, session],
    ).unwrap();
    let server = FixtureEngine::start(directory.path());
    let route = "/sessions/timeline/read";
    let main = server.ok(route, &bearer, json!({"session_id":session,"limit":1}));
    assert_eq!(
        main,
        server.ok(route, &bearer, json!({"session_id":session,"agent_id":"m","limit":1})),
    );
    assert_eq!(main["snapshot"]["agent_id"], "m");
    let left = server.ok(route, &bearer, json!({"session_id":session,"agent_id":"left","limit":1}));
    let right = server.ok(route, &bearer, json!({"session_id":session,"agent_id":"right","limit":1}));
    for (agent, opening) in [("left", &left), ("right", &right)] {
        assert_eq!(opening["snapshot"]["agent_id"], agent);
        assert_eq!(opening["snapshot"]["main_agent_id"], "m");
        assert_eq!(opening["snapshot"]["metadata"], json!({"label":"fixture"}));
        assert_eq!(opening["snapshot"]["agents"][0]["last_title"], agent);
        assert_eq!(opening["items"][0]["item_id"], agent);
        assert_eq!(opening["items"][1]["item_id"], format!("{agent}-answer"));
        let history = server.ok(route, &bearer, json!({
            "session_id": session, "agent_id":agent, "limit":1, "before":opening["before"],
        }));
        assert_eq!(history["items"][0]["item_id"], format!("{agent}-older"));
        assert_eq!(history["before"], Value::Null);
        let detail = server.ok(route, &bearer, json!({"session_id":session,"agent_id":agent,"run_id":agent}));
        assert_eq!(detail["items"][0]["item_id"], format!("{agent}-answer"));
    }
    for (route, request) in [
        (route, json!({"session_id":session,"agent_id":"right","before":left["before"]})),
        (route, json!({"session_id":session,"agent_id":"m","before":left["before"]})),
        (route, json!({"session_id":session,"agent_id":"left","before":left["observation_cursor"]})),
        ("/sessions/updates/subscribe", json!({"session_id":session,"agent_id":"right","observation_cursor":left["observation_cursor"]})),
        ("/sessions/updates/subscribe", json!({"session_id":session,"agent_id":"left","observation_cursor":left["before"]})),
    ] {
        let (status, error) = server.post(route, Some(&bearer), request);
        assert_eq!(status, 400);
        assert_eq!(error["error"], "INVALID_ARGUMENT");
    }
    let (status, error) = server.post(route, Some(&bearer), json!({
        "session_id":session, "agent_id":"right", "run_id":"left",
    }));
    assert_eq!((status, error["error"].as_str()), (400, Some("RUN_NOT_FOUND")));
    let foreign = server.ok(route, &other_bearer, json!({"session_id":session,"agent_id":"left"}));
    assert_eq!(foreign["snapshot"]["metadata"], json!({"label":"other fixture"}));
    assert!(foreign["items"].as_array().unwrap().is_empty());
    for (path, request) in [
        (route, json!({"session_id":session,"agent_id":"left","before":left["before"]})),
        ("/sessions/updates/subscribe", json!({
            "session_id":session,"agent_id":"left","observation_cursor":left["observation_cursor"],
        })),
    ] {
        let (status, error) = server.post(path, Some(&other_bearer), request);
        assert_eq!((status, error["error"].as_str()), (400, Some("INVALID_ARGUMENT")));
    }

    let client = reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap();
    let base_url = format!("http://{}", server.address);
    let run = main["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == rewind_run)
        .expect("the latest main-agent Run is present on the first page");
    let checkpoint = &run["rewind_checkpoint_id"];
    assert!(checkpoint.is_string());
    let rewound = server.ok("/sessions/rewind", &bearer, json!({
        "session_id":session, "request_id":"rewind-main-observation", "checkpoint_id":checkpoint,
    }));
    assert_eq!(rewound["status"], "rewound");
    let history_changed = json!({"reason":"history_changed"});
    assert!(main["before"].is_string());
    assert_eq!(
        server.ok(route, &bearer, json!({"session_id":session, "before":main["before"]})),
        json!({"reset":history_changed}),
    );
    let mut stale_main = session_events::SessionEvents::subscribe(
        &client, &base_url, &bearer, &session, &main["observation_cursor"], HTTP_BUDGET,
    ).await;
    assert_eq!(stale_main.until(|event, _| event == "reset").await, (None, history_changed));

    for (agent, opening) in [("left", &left), ("right", &right)] {
        let history = server.ok(route, &bearer, json!({
            "session_id":session, "agent_id":agent, "limit":1, "before":opening["before"],
        }));
        assert_eq!(history["items"][0]["item_id"], format!("{agent}-older"));
        assert_eq!(history["before"], Value::Null);
        assert_eq!(
            server.ok(route, &bearer, json!({"session_id":session, "agent_id":agent, "limit":1})),
            *opening,
        );
    }

    // Commit the child projections while disconnected, without a bus notification.
    let tx = db.unchecked_transaction().unwrap();
    for (agent, revision) in [("left", 102), ("right", 112)] {
        let title = format!("Updated {agent}");
        tx.execute("UPDATE view_agent SET rev = ?4, agent_rev = ?4, last_title = ?5
            WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3",
            rusqlite::params![OWNER, session, agent, revision, title]).unwrap();
        tx.execute("UPDATE view_timeline SET rev = ?4, last_seq = ?4, payload = ?5
            WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND entry_key = ?6",
            rusqlite::params![OWNER, session, agent, revision,
                json!({"content":title}).to_string(), format!("{agent}-answer")]).unwrap();
    }
    tx.commit().unwrap();
    let subscribe = |agent: &str, opening: &Value| {
        session_events::SessionEvents::subscribe_request(
            &client, &base_url, &bearer,
            json!({"session_id":session, "agent_id":agent, "observation_cursor":opening["observation_cursor"]}),
            HTTP_BUDGET,
        )
    };
    let (mut left_events, mut right_events) = tokio::join!(subscribe("left", &left), subscribe("right", &right));
    for (agent, events) in [("left", &mut left_events), ("right", &mut right_events)] {
        let (id, update) = events.until(|event, _| event == "update").await;
        let reopened = server.ok(route, &bearer, json!({"session_id":session, "agent_id":agent, "limit":1}));
        assert_eq!(reopened["snapshot"]["agents"][0]["last_title"], format!("Updated {agent}"));
        assert_eq!(update["snapshot"], reopened["snapshot"]);
        assert_eq!(update["upsert_items"], json!([reopened["items"][1]]));
        assert_eq!(id.as_deref(), reopened["observation_cursor"].as_str());
    }
    db.execute("UPDATE products SET status = 'disabled' WHERE id = ?1", [OWNER]).unwrap();
    for events in [&mut left_events, &mut right_events] {
        let (cursor, closed) = events.until(|event, _| event == "closed").await;
        assert!(cursor.is_none());
        assert_eq!(closed, json!({"reason":"access_revoked"}));
    }
}

// @scenario session-history-lazy-runs@f9b42dd652625d22
#[tokio::test]
async fn session_history_preloads_two_terminal_runs_including_an_empty_run() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let (session, revision) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let position = i64::try_from(revision).unwrap() + 1;
    db.execute(
        "INSERT INTO view_timeline
             (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, request_id, payload)
         VALUES (?1, ?2, 'm', ?3, 0, 'follow-up', ?3, ?3, 'fixture-run', 'input.received', 'follow-up',
                 '{\"request_id\":\"follow-up\",\"kind\":\"user_message\",\"wake\":false,\"compaction_intent\":false}')",
        rusqlite::params![OWNER, session, position],
    ).unwrap();
    db.execute(
        "INSERT INTO view_timeline
             (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, payload)
         VALUES (?1, ?2, 'm', ?3, 0, 'empty-run', ?3, ?3, 'empty-run', 'run', '{\"outcome\":\"completed\"}')",
        rusqlite::params![OWNER, session, position + 1],
    ).unwrap();
    db.execute(
        "UPDATE view_agent SET rev = ?3 WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'm'",
        rusqlite::params![OWNER, session, position + 1],
    ).unwrap();

    let server = FixtureEngine::start(directory.path());
    let route = "/sessions/timeline/read";
    let summary = server.ok(route, &bearer, json!({"session_id":session,"limit":100}));
    let items = summary["items"].as_array().unwrap();
    assert_eq!(summary["before"], Value::Null);
    assert!(items.iter().any(|item| item["request_id"] == "first-input"));
    assert!(!items.iter().any(|item| item["request_id"] == "follow-up"));
    assert!(!items.iter().any(|item| item["kind"] == "assistant_message"));
    let opening = server.ok(route, &bearer, json!({"session_id":session,"limit":2,"expand_recent":2}));
    assert_eq!(opening["complete_run_ids"], json!(["fixture-run", "empty-run"]));
    assert!(opening["items"].as_array().unwrap().iter().any(|item| item["request_id"] == "follow-up"));
    for id in ["fixture-run", "empty-run"] {
        let detail = server.ok(route, &bearer, json!({"session_id":session,"run_id":id}));
        let public = opening["items"].as_array().unwrap();
        let run = public.iter().find(|item| item["item_id"] == id).unwrap();
        let items: Vec<_> = public.iter()
            .filter(|item| item["run_id"] == id && item["kind"] != "run").collect();
        assert_eq!(items.is_empty(), id == "empty-run");
        if id == "fixture-run" {
            assert!(items.iter().any(|item| item["kind"] == "assistant_message"));
        }
        assert_eq!(detail, json!({"run":run,"items":items}));
    }
    let limited = server.ok(route, &bearer, json!({"session_id":session,"limit":1,"expand_recent":2}));
    assert_eq!(limited["complete_run_ids"], json!(["empty-run"]));
    let older = server.ok(route, &bearer, json!({"session_id":session,"before":limited["before"],"limit":1}));
    assert_eq!(older["before"], Value::Null);
    assert!(older.get("complete_run_ids").is_none());
    assert!(older["items"].as_array().unwrap().iter().any(|item| item["item_id"] == "fixture-run"));
}

// @scenario input-receipt-read@093bd1f52c0de275
#[tokio::test]
async fn session_fork_accepts_the_public_checkpoint_and_replays_the_original_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let (source, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let server = FixtureEngine::start(directory.path());
    let page = server.ok("/sessions/timeline/read", &bearer, json!({"session_id": source}));
    let checkpoint = page["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "checkpoint"
            && item["checkpoint_actions"].as_array().is_some_and(|actions| actions.contains(&json!("fork")))).unwrap();
    assert_eq!(checkpoint["checkpoint_actions"], json!(["fork", "rewind"]));
    let run = page["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == "fixture-run").unwrap();
    assert_eq!(run["fork_checkpoint_id"], checkpoint["checkpoint_id"]);
    assert_eq!(run["rewind_checkpoint_id"], "cp-0");
    let detail = server.ok(
        "/sessions/timeline/read",
        &bearer,
        json!({"session_id": source, "agent_id": "m", "run_id": "fixture-run"}),
    );
    assert_eq!(detail["run"]["fork_checkpoint_id"], run["fork_checkpoint_id"]);
    assert_eq!(detail["run"]["rewind_checkpoint_id"], run["rewind_checkpoint_id"]);
    let request = json!({
        "session_id": source, "request_id": "same-fork", "checkpoint_id": checkpoint["checkpoint_id"],
    });
    let receipt = server.ok("/sessions/fork", &bearer, request.clone());
    assert_eq!(receipt["status"], "created");
    assert_eq!(receipt["request_id"], "same-fork");
    assert_eq!(receipt["main_agent_id"], "m");
    assert_ne!(receipt["session_id"], source);
    assert_eq!(server.ok("/sessions/fork", &bearer, request.clone()), receipt);

    let target = server.ok("/sessions/timeline/read", &bearer, json!({"session_id": receipt["session_id"]}));
    assert_eq!(target["snapshot"]["activity"], "idle");
    assert_eq!(server.ok("/sessions/inputs/read", &bearer, json!({
        "session_id": receipt["session_id"], "request_id":"first-input"
    }))["status"], "unknown");
    let marker = target["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "session.forked").unwrap();
    assert_eq!(marker["source_session_id"], source);
    assert_eq!(marker["checkpoint_id"], checkpoint["checkpoint_id"]);
    assert_eq!(marker["copied_through_seq"], checkpoint["rev"]);

    let mut different = request;
    different["checkpoint_id"] = json!("cp-2");
    let (status, error) = server.post("/sessions/fork", Some(&bearer), different);
    assert_eq!(status, 409);
    assert_eq!(error["error"]["code"], "REQUEST_CONFLICT");
}

// @scenario rewind-completion-receipt@4948e4c1fd02f7fa
// @scenario input-receipt-read@093bd1f52c0de275
#[tokio::test]
async fn session_rewind_from_checkpoint_replays_success_without_changing_history_twice() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    store.product_put(OTHER, "foreign fixture", &public_key).await.unwrap();
    let signer = SigningKey::new(key);
    let bearer = jwt(&signer, OWNER);
    let other = jwt(&signer, OTHER);
    let (session, _) = seed_run(
        &store, "openai-responses", "http://fixture.invalid", None, Value::Null,
    ).await;
    store.submit_pending_config_patch(PreparedUserMessage {
        product: ProductSource {
            product_id: OWNER,
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        },
        session_id: &session,
        agent_id: "m",
        request_id: "rewind-fixture-second-input",
        body: "Second question",
        title: None,
        config: &Default::default(),
        metadata: None,
    }, json!({"agent":{"system_prompt":"Second system prompt"}}).as_object().unwrap()).await.unwrap();
    let later_run = "rewind-fixture-second-run";
    finish_seeded_run(&store, &session, later_run, "Second reply", Value::Null).await;

    let server = FixtureEngine::start(directory.path());
    let timeline = || server.ok("/sessions/timeline/read", &bearer, json!({"session_id":session}));
    let starting = timeline();
    let starting_page = server.ok("/sessions/timeline/read", &bearer, json!({"session_id":session,"limit":1}));
    assert!(starting_page["before"].is_string());
    let items = starting["items"].as_array().unwrap();
    assert!(items.iter().any(|item| item["run_id"] == later_run));
    let origin = items.iter().find(|item| {
        item["kind"] == "checkpoint" && item["checkpoint_id"] == "cp-0"
    }).expect("the timeline publishes the session origin as a checkpoint");
    assert_eq!(origin["checkpoint_actions"], json!(["rewind"]));
    let run = items.iter().find(|item| item["kind"] == "run" && item["run_id"] == later_run).unwrap();
    let checkpoint = items.iter().find(|item| {
        item["kind"] == "checkpoint" && item["checkpoint_id"] == run["rewind_checkpoint_id"]
    }).unwrap();
    assert_ne!(checkpoint["checkpoint_id"], origin["checkpoint_id"]);
    let request = json!({
        "session_id":session, "request_id":"original-rewind", "checkpoint_id":checkpoint["checkpoint_id"],
    });
    let receipt = server.ok("/sessions/rewind", &bearer, request.clone());
    assert_eq!(receipt, json!({
        "session_id":session, "request_id":"original-rewind", "status":"rewound",
    }));
    assert!(checkpoint["checkpoint_actions"].as_array().unwrap().contains(&json!("rewind")));

    let client = reqwest::Client::new();
    let mut stale = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", server.address), &bearer, &session,
        &starting["observation_cursor"], HTTP_BUDGET,
    ).await;
    let (id, reset) = stale.until(|event, _| event == "reset").await;
    assert!(id.is_none());
    assert_eq!(reset, json!({"reason":"history_changed"}));
    assert_eq!(
        server.ok("/sessions/timeline/read", &bearer, json!({
            "session_id": session, "before": starting_page["before"]
        })),
        json!({"reset":{"reason":"history_changed"}}),
    );

    let rewound = timeline();
    for (request_id, expected) in [("first-input", "read"), ("rewind-fixture-second-input", "unknown")] {
        assert_eq!(server.ok("/sessions/inputs/read", &bearer, json!({
            "session_id":session, "request_id":request_id,
        }))["status"], expected);
    }
    let items = rewound["items"].as_array().unwrap();
    assert!(items.iter().any(|item| item["run_id"] == "fixture-run"));
    assert!(!items.iter().any(|item| item["run_id"] == later_run));
    assert_ne!(rewound["observation_cursor"], starting["observation_cursor"]);
    assert_eq!(server.ok("/sessions/rewind", &bearer, request.clone()), receipt);
    assert_eq!(timeline(), rewound);
    let db = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let markers: i64 = db.query_row(
        "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'session.rewound'",
        [&session],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(markers, 1);
    let mut conflict = request.clone();
    conflict["checkpoint_id"] = origin["checkpoint_id"].clone();
    let (status, body) = server.post("/sessions/rewind", Some(&bearer), conflict);
    assert_eq!((status, body["error"]["code"].as_str()), (409, Some("REQUEST_CONFLICT")));
    let (status, body) = server.post("/sessions/rewind", Some(&other), request.clone());
    assert_eq!((status, body["error"]["code"].as_str()), (400, Some("SESSION_NOT_FOUND")));
    let (status, body) = server.post("/sessions/rewind", None, request.clone());
    assert_eq!((status, body["error"]["code"].as_str()), (401, Some("UNAUTHORIZED")));
    let reset_to_origin = json!({
        "session_id":session, "request_id":"rewind-origin", "checkpoint_id":origin["checkpoint_id"],
    });
    let lease = store.acquire_lease(&session, "m", "rewind-busy-fixture").await.unwrap().unwrap();
    let (status, body) = server.post("/sessions/rewind", Some(&bearer), reset_to_origin.clone());
    assert_eq!((status, body["error"]["code"].as_str()), (400, Some("AGENT_BUSY")));
    assert_eq!(server.ok("/sessions/rewind", &bearer, request.clone()), receipt);
    assert!(store.release_lease(&session, "m", &lease.token).await.unwrap());
    assert_eq!(
        server.ok("/sessions/rewind", &bearer, reset_to_origin)["status"],
        "rewound",
    );
    let origin_page = timeline();
    assert!(!origin_page["items"].as_array().unwrap().iter().any(|item| item["kind"] == "run"));
    assert_eq!(server.ok("/sessions/rewind", &bearer, request), receipt);
    assert_eq!(timeline(), origin_page);
}

// @scenario device-tool-inventory-stability@87fc6ea3ebd565c1
#[tokio::test]
async fn context_tools_use_the_committed_role_and_allowlist() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let (session, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let device = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    device.set_nonblocking(true).unwrap();
    let device_url = format!("http://{}", device.local_addr().unwrap());
    let config = json!({
        "tools":["WaitMailbox","ListSubagents","Read","Bash"],
        "model":{"name":"fixture-model","provider":"openai-responses","base_url":SECRET},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"remote","path":"/work"}]},
        "devices":{"list":[{"id":"remote","type":"http","root":"/work",
            "base_url":device_url,"token":{"$secret":{"ct":SECRET}}}]},
        "permission":{"description":"fixture","presence":"unattended","attitude":"proceed",
            "paths":{"write":{"allow":[]}}},
    });
    db.execute(
        "UPDATE view_agent SET config = ?2 WHERE session_id = ?1 AND agent_id = 'm'",
        rusqlite::params![session, config.to_string()],
    ).unwrap();
    // Deliberately give the child a name that must not grant it main-agent tools.
    db.execute(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
             creation_state, status, config, config_seq, folded_through, rev, agent_rev, inbox_rev)
         SELECT session_id, 'main', product_id, agent_id, 'created', 'idle', config,
                config_seq, 0, 0, 0, 0
           FROM view_agent WHERE session_id = ?1 AND agent_id = 'm'",
        [&session],
    ).unwrap();
    let server = FixtureEngine::start(directory.path());
    let read = |agent_id| {
        let reply = server.ok(
            "/v1/sessions/context",
            &bearer,
            json!({"session_id":session, "agent_id":agent_id}),
        );
        assert!(!reply.to_string().contains(&device_url));
        reply["wire"]["request"]["tools"].clone()
    };
    fn names(tools: &Value) -> Vec<&str> {
        tools.as_array().unwrap().iter().map(|tool| tool["name"].as_str().unwrap()).collect()
    }
    let selected = read("m");
    assert_eq!(names(&selected), ["Read", "WaitMailbox", "ListSubagents", "Bash"]);
    assert_eq!(names(&read("main")), ["Read", "WaitMailbox", "Bash"]);
    db.execute(
        "UPDATE view_agent SET config = json_remove(config, '$.workspaces.active'),
         config_seq = config_seq + 1 WHERE session_id = ?1 AND agent_id = 'm'",
        [&session],
    ).unwrap();
    assert_eq!(read("m").to_string(), selected.to_string());
    db.execute(
        "UPDATE view_agent SET config = json_set(config, '$.tools', json('[\"WaitMailbox\"]')),
         config_seq = config_seq + 1 WHERE session_id = ?1 AND agent_id = 'm'",
        [&session],
    )
    .unwrap();
    assert_eq!(names(&read("m")), ["WaitMailbox"]);
    assert_eq!(device.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
}

// @proves SV-15
#[tokio::test]
async fn context_declares_unavailable_catalogue_and_preserves_messages() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let (session, revision) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    let server = FixtureEngine::start(directory.path());
    let read = || server.ok("/v1/sessions/context", &bearer, json!({"session_id":session,"agent_id":"m"}));
    let intact = read();
    assert_eq!(intact["projection_status"], "available");
    assert!(intact["wire"]["request"]["tools"].as_array().is_some());
    assert_eq!(intact["rev"], revision);
    assert!(!intact["entries"].as_array().unwrap().is_empty());
    assert!(!intact["background_messages"].as_array().unwrap().is_empty());

    let assert_unavailable = |case: &str| {
        let reply = read();
        assert_eq!(reply["projection_status"], "projection_unavailable", "{case}");
        assert!(reply.get("mounts").is_none(), "{case}");
        assert!(reply.get("wire").is_none(), "{case}");
        for field in ["rev", "entries", "background_messages"] {
            assert_eq!(reply[field], intact[field], "{case}: {field}");
        }
    };
    let replace_catalogue = |content: Value| {
        assert_eq!(db.execute(
            "UPDATE view_agent SET tool_sources = ?2 WHERE session_id = ?1 AND agent_id = 'm'",
            rusqlite::params![session, content.to_string()],
        ).unwrap(), 1);
    };
    let catalogue = |resolution: Value| json!({
        "current":{"fixture":{"resolution":resolution,"definition_seq":null}}, "discovered":{}
    });
    replace_catalogue(catalogue(json!({"name":"fixture","kind":"mcp","status":"ok"})));
    assert_unavailable("missing tool definitions");

    let mut tool = json!({
        "name":"fixture.echo", "wire_name":"fixture__echo", "title":"Echo", "description":"Echo text",
        "input_schema":{"type":"object"}, "annotations":{}, "read_only":true, "operation":"call",
    });
    db.execute(
        "UPDATE view_agent SET config = json_set(config, '$.mcps', json(?2))
         WHERE session_id = ?1 AND agent_id = 'm'",
        rusqlite::params![session, json!([{"name":"fixture","transport":"http"}]).to_string()],
    ).unwrap();
    let resolved = |tool: &Value| catalogue(json!({
        "name":"fixture","kind":"mcp","status":"ok","tools":[tool]
    }));
    replace_catalogue(resolved(&tool));
    db.execute(
        "UPDATE view_agent SET config = json_set(config, '$.agent_label', 'Reviewer',
            '$.skills', json(?2), '$.permission', json(?3)) WHERE session_id = ?1 AND agent_id = 'm'",
        rusqlite::params![session, json!([{"name":"review","description":"Review a change","device":"local","path":"/skills/review"}]).to_string(),
            json!({"presence":"attended","attitude":"ai_review","rules":[{"tools":"Write","decision":"ask"}],
                "reviewer":{"model":{"api_key":"private-reviewer-key"}}}).to_string()],
    ).unwrap();
    let complete = read();
    assert_eq!(complete["projection_status"], "available");
    let mounts = &complete["mounts"];
    assert_eq!(mounts["skills"][0]["path"], "/skills/review");
    assert_eq!(mounts["permission"]["rules"][0]["decision"], "ask");
    assert!(mounts["permission"].get("reviewer").is_none());
    assert!(!mounts.to_string().contains("private-reviewer-key"));
    assert!(mounts["mcps"][0]["tools"][0].get("output_schema").is_none());
    assert!(complete["wire"]["request"]["tools"].as_array().unwrap().iter().any(|definition| {
        definition["name"] == "fixture__echo"
    }));

    tool["description"] = json!("x".repeat(2 * 1024 * 1024));
    replace_catalogue(resolved(&tool));
    assert_unavailable("private catalogue over budget");
}

// SK-09: a history read carries exactly its declared fields. The context and
// context-entries reads used to accept an unknown key silently, unlike the
// input-receipt and hook-diagnostic reads; an unknown key is now a wrong request
// on every observe surface, and the journal read (whose target is flattened into
// the window) rejects it the same way.
// @proves SK-09
#[tokio::test]
async fn history_reads_reject_an_unknown_field_on_every_observe_surface() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let (session, _revision) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let server = FixtureEngine::start(directory.path());
    // The declared request of each surface is accepted, so the 400 below is the
    // unknown key alone and not a broken fixture.
    let target = json!({"session_id":session,"agent_id":"m"});
    for (path, body) in [
        ("/v1/sessions/context", target.clone()),
        ("/v1/sessions/context-entries", target.clone()),
        ("/v1/journal", json!({"session_id":session,"agent_id":"m","limit":1})),
    ] {
        let (status, _) = server.post(path, Some(&bearer), body);
        assert_eq!(status, 200, "{path}: the declared fields are accepted");
    }
    for path in ["/v1/sessions/context", "/v1/sessions/context-entries", "/v1/journal"] {
        let mut unknown = target.clone();
        unknown["unexpected"] = json!("field");
        let (status, reply) = server.post(path, Some(&bearer), unknown);
        assert_eq!(status, 400, "{path}: {reply}");
        assert_eq!(reply["error"], "INVALID_ARGUMENT", "{path}: {reply}");
        // A misspelt declared key is an unknown key too, not a silently defaulted read.
        let mut misspelt = target.clone();
        misspelt.as_object_mut().unwrap().remove("agent_id");
        misspelt["agent"] = json!("m");
        let (status, reply) = server.post(path, Some(&bearer), misspelt);
        assert_eq!(status, 400, "{path}: {reply}");
        assert_eq!(reply["error"], "INVALID_ARGUMENT", "{path}: {reply}");
    }
}

#[tokio::test]
async fn context_reads_use_the_committed_catalog_model_and_budget() {
    assert_catalog_context_budget(Some(123)).await;
}

#[tokio::test]
async fn context_estimate_uses_the_same_catalog_projection_as_the_detail() {
    assert_catalog_context_budget(None).await;
}

async fn assert_catalog_context_budget(confirmed_usage: Option<u64>) {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&directory.path().join("engine.db"), NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let source = ProductSource {
        product_id: OWNER,
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let SessionAdmission::Created(session) = store.create_session_current(
        NewSession {
            product: source, request_id: "catalog-context", main_agent_id: "m", metadata: None,
        },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh fixture") };
    let config = json!({
        "agent": {
            "model_policy":{"model_id":"active"},
            "system_prompt":"Catalogue system prompt",
            "tools":[],
        },
        "models":[
            {"id":"inactive","name":"wrong-model","provider":"openai-chat",
             "base_url":"http://fixture.invalid","context_window_tokens":16000},
            {"id":"active","name":"fixture-model","provider":"openai-responses",
             "base_url":"http://fixture.invalid","context_window_tokens":32000}
        ]
    });
    store.submit_pending_message(PreparedUserMessage {
        product: source, session_id: &session, agent_id: "m", request_id: "message",
        body: "Fixture catalogue context", title: None, config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
    let lease = store.acquire_lease(&session, "m", "fixture").await.unwrap().unwrap().token;
    let opened = store.open_run(&session, "m", "fixture-run", &lease).await.unwrap().unwrap();
    let reply = encode_message(&Message::Assistant(AssistantMessage {
        content: "Fixture reply".into(),
        ..AssistantMessage::default()
    })).unwrap();
    let model_usage = confirmed_usage.map(|total| json!({"prompt_tokens":total - 4,"completion_tokens":4}));
    let batch = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":reply,
            "usage":model_usage
        })),
        row(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        row(RunRowKind::RunEnded, "terminal", json!({
            "outcome":"completed","stop_reason":{"kind":"model_completed","text":"Complete"}
        })),
    ];
    let mut expected = opened.snapshot.version;
    for rows in [&batch[..2], &batch[2..]] {
        let RunCommitOutcome::Committed { version, .. } = store.commit_run(RunCommit {
            product_id: OWNER, session_id: &session, agent_id: "m", run_id: "fixture-run",
            lease: &lease, expected, rows,
        }).await.unwrap() else { panic!("fresh fixture commit") };
        expected = version;
    }
    let server = FixtureEngine::start(directory.path());
    let target = json!({"session_id": session, "agent_id":"m"});
    let details = server.ok("/v1/sessions/context", &bearer, target);
    assert_eq!(details["projection_status"], "available");
    assert_eq!(details["wire"]["provider"], "openai-responses");
    assert_eq!(details["wire"]["request"]["model"], "fixture-model");
    assert!(details["system_messages"][1]["content"].as_str().unwrap().contains("Catalogue system prompt"));
    let opening = server.ok("/sessions/timeline/read", &bearer, json!({"session_id":session}));
    assert_eq!(opening["snapshot"]["agents"][0]["rev"], details["rev"]);
    let usage = &opening["snapshot"]["agents"][0]["context_usage"];
    assert_eq!(usage["window"], 32000);
    assert_eq!(usage["compact_at"], 25600);
    assert_eq!(usage["used"], details["wire"]["token_distribution"]["total_estimated"]);
    if let Some(total) = confirmed_usage {
        assert_eq!(usage["used"], total);
        assert_eq!(usage["basis"], "usage");
    } else {
        assert!(usage["used"].as_u64().unwrap() > 0);
        assert_eq!(usage["basis"], "estimate");
    }
}

#[tokio::test]
// @scenario context-media-projection@7a70e909d2888445
// @scenario context-view-transforms@a64c8d2a68f1d8b5
// @scenario image-pipeline@1b9461ee5417cad8
// @scenario inbox-handover-to-timeline@e75ba943e9beeb7a
async fn exposes_six_history_routes_with_scoped_json_and_consistent_revision() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(
        &directory.path().join("engine.db"),
        NonZeroU16::new(4).unwrap(),
    )
    .await
    .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    for id in [OWNER, OTHER] {
        store.product_put(id, "fixture", &public_key).await.unwrap();
    }
    let model_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    model_probe.set_nonblocking(true).unwrap();
    let model_url = format!("http://{}", model_probe.local_addr().unwrap());
    let (session, rev) = seed_run(
        &store, "openai-chat", &model_url, None,
        json!({"prompt_tokens": 12011, "completion_tokens": 34}),
    ).await;
    let (responses, responses_rev) = seed_run(
        &store, "openai-responses", &model_url, None,
        json!({"prompt_tokens": 0, "completion_tokens": 0}),
    ).await;
    let (anthropic, anthropic_rev) = seed_run(
        &store, "anthropic-messages", &model_url, None,
        json!({"prompt_tokens": 123456, "completion_tokens": null}),
    ).await;
    let (with_media, media_rev) = seed_run(
        &store, "openai-responses", &model_url, Some(&["image/p?g"]), Value::Null,
    ).await;
    let signer = SigningKey::new(key);
    let bearer = jwt(&signer, OWNER);
    let other = jwt(&signer, OTHER);
    let server = FixtureEngine::start(directory.path());
    let create = server.ok(
        "/sessions/create",
        &bearer,
        json!({"request_id":"empty-session", "metadata":{}}),
    );
    let new_session = create["session_id"].as_str().unwrap();
    let status = server.ok(
        "/sessions/status/read",
        &bearer,
        json!({"session_ids":[session,new_session,session,"missing"]}),
    );
    assert_eq!(status["items"].as_array().unwrap().len(), 3);
    assert_eq!(
        status["items"][0]["summary"]["last_completed"]["run_id"],
        "fixture-run"
    );
    assert!(status["items"][0]["summary"]["last_activity_at"].is_number());
    let empty = server.ok("/sessions/timeline/read", &bearer, json!({"session_id":new_session}));
    assert_eq!(empty["snapshot"]["metadata"], json!({}));
    assert_eq!(
        status["items"][2],
        json!({"session_id":"missing","result":"not_found"})
    );
    assert_eq!(
        server.ok(
            "/sessions/status/read",
            &other,
            json!({"session_ids":[session]})
        ),
        json!({"items":[{"session_id":session,"result":"not_found"}]})
    );
    let target = json!({"session_id":session,"agent_id":"m"});
    let timeline_route = "/sessions/timeline/read";
    let timeline = server.ok(timeline_route, &bearer, target.clone());
    assert_eq!(timeline["snapshot"]["agents"][0]["agent_id"], "m");
    assert_eq!(timeline["snapshot"]["agents"][0]["model"]["id"], "fixture-id");
    assert_eq!(timeline["snapshot"]["metadata"], json!({"label":"fixture"}));
    assert_eq!(timeline["snapshot"]["agents"][0]["rev"], rev);
    assert_eq!(timeline["before"], Value::Null);
    assert_eq!(timeline["snapshot"]["agents"][0]["status"], "idle");
    let items = timeline["items"].as_array().unwrap();
    let run = items
        .iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == "fixture-run")
        .unwrap();
    assert_eq!(run["trigger"]["request_id"], "first-input");
    let answer = items
        .iter()
        .find(|item| item["kind"] == "assistant_message" && item["run_id"] == "fixture-run")
        .unwrap();
    assert_eq!(answer["text"], "fixture reply");
    let input = items
        .iter()
        .find(|item| item["kind"] == "input" && item["request_id"] == "first-input")
        .unwrap();
    // V-13: the 9000-byte input body reaches the timeline card whole; the former
    // 4096-byte clip with its ellipsis is gone.
    let preview = input["input"]["text"].as_str().unwrap();
    assert_eq!(preview, "字".repeat(3000));
    assert!(!preview.ends_with('…'));
    let mut journal_query = target.clone();
    journal_query["limit"] = json!(1);
    let journal = server.ok("/v1/journal", &bearer, journal_query.clone());
    assert_eq!(journal["items"][0]["type"], "run.ended");
    assert_eq!(journal["page"]["has_more"], true);
    journal_query["before_seq"] = journal["page"]["next_before_seq"].clone();
    assert_eq!(
        server.ok("/v1/journal", &bearer, journal_query)["items"][0]["type"],
        "step.ended"
    );
    let entries = server.ok("/v1/sessions/context-entries", &bearer, target.clone());
    assert_eq!(entries["rev"], rev);
    assert_eq!(entries["entries"][0]["content"], "字".repeat(3000));
    let user_source_id = entries["entries"][0]["id"].as_str().unwrap();
    assert!(user_source_id.starts_with("context:"));
    assert!(entries.get("background_messages").is_none());
    assert!(entries.get("wire").is_none());
    let empty = server.ok(
        "/v1/sessions/context",
        &bearer,
        json!({"session_id":new_session,"agent_id":"m"}),
    );
    assert_eq!(empty["projection_status"], "no_effective_config");
    assert!(empty.get("wire").is_none());
    assert_eq!(empty["system_messages"], json!([]));
    let persona = "<\\user-defined-system-prompt>\nFixture system prompt\n<\\/user-defined-system-prompt>";
    for (session_id, expected_rev, protocol, native_root, index, baseline) in [
        // CF-22: engine rules, persona and the identity chapter precede the user turn.
        (session.as_str(), rev, "openai-chat", "messages", 3, Some(12045_u64)),
        (
            responses.as_str(),
            responses_rev,
            "openai-responses",
            "input",
            3,
            Some(0),
        ),
        (
            anthropic.as_str(),
            anthropic_rev,
            "anthropic-messages",
            "messages",
            0,
            None,
        ),
    ] {
        let context = server.ok(
            "/v1/sessions/context",
            &bearer,
            json!({"session_id":session_id,"agent_id":"m"}),
        );
        assert_eq!(context["rev"], expected_rev);
        let system_messages = context["system_messages"].as_array().unwrap();
        // CF-22: the identity chapter closes the slot for the observed agent.
        assert_eq!(system_messages.len(), 3);
        assert_eq!(system_messages[0]["id"], "system:engine:0");
        assert!(system_messages[0]["content"].as_str().unwrap().starts_with("# Working instructions"));
        assert_eq!(system_messages[1]["id"], "system:persona:0");
        assert_eq!(system_messages[1]["content"], persona);
        assert_eq!(system_messages[2]["id"], "system:identity:0");
        assert_eq!(system_messages[2]["source"], "identity");
        assert!(
            system_messages[2]["content"]
                .as_str()
                .unwrap()
                .contains(&format!(r#"session "{session_id}" and agent "m""#)),
            "{}",
            system_messages[2]["content"],
        );
        assert_eq!(
            context["background_messages"][0]["content"],
            "字".repeat(3000)
        );
        assert_eq!(
            context["background_messages"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["kind"],
            "injection_footer"
        );
        let wire = &context["wire"];
        assert_eq!(wire["provider"], protocol);
        let request = &wire["request"];
        assert_eq!(request["model"], "fixture-model");
        assert!(request.get("id").is_none());
        assert!(request.get("base_url").is_none());
        assert!(request.get("extra_headers").is_none());
        assert!(request.get("unrecognized").is_none());
        assert_eq!(request["temperature"], 0.25);
        assert_eq!(request["top_p"], 0.75);
        assert_eq!(
            request[if protocol == "openai-responses" {
                "max_output_tokens"
            } else {
                "max_tokens"
            }],
            2048
        );
        let system = if protocol == "anthropic-messages" {
            &request["system"]
        } else {
            assert_eq!(request[native_root][1]["content"], persona);
            assert!(
                request[native_root][2]["content"].as_str().unwrap().starts_with("# Current identity\n"),
                "{protocol}: identity chapter precedes the user turn",
            );
            &request[native_root][0]["content"]
        };
        assert!(system.as_str().unwrap().starts_with("# Working instructions"));
        // SV-01: the request preview carries the user turn whole — the same complete
        // body `entries[0].content` already carries above — inside its <user> wrapper.
        let user = request[native_root][index]["content"].as_str().unwrap();
        assert!(user.starts_with("<user received_at=") && user.contains(">字") && user.ends_with("</user>"),
            "{protocol}: the user turn is wrapped, not clipped");
        assert!(user.contains(&"字".repeat(3000)), "{protocol}: the body is complete");
        let user_card = wire["cards"]
            .as_array()
            .unwrap()
            .iter()
            .find(|card| card["kind"] == "user")
            .unwrap();
        assert_eq!(user_card["source_ids"][0], context["entries"][0]["id"]);
        if protocol == "openai-chat" {
            assert_eq!(user_card["source_ids"][0], user_source_id);
        }
        assert_eq!(user_card["entries"][0]["path"], json!([native_root, index]));
        assert_eq!(user_card["entries"][0]["blocks"][0]["text"], user);
        let tool_names: Vec<_> = request["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("{protocol}: missing model tool declarations"))
            .iter()
            .map(|tool| tool.get("function").unwrap_or(tool)["name"].as_str().unwrap())
            .collect();
        assert_eq!(tool_names, ["WaitMailbox", "ListSubagents"], "{protocol}");
        assert!(wire["tool_tokens_estimated"].as_u64().unwrap() > 0);
        assert_eq!(wire["system_sections"][0]["source"], "engine");
        assert_eq!(wire["system_sections"][1]["source"], "persona");
        let distribution = &wire["token_distribution"];
        let opening = server.ok("/sessions/timeline/read", &bearer, json!({"session_id":session_id}));
        let agent = &opening["snapshot"]["agents"][0];
        assert_eq!(agent["rev"], expected_rev);
        let usage = &agent["context_usage"];
        assert_eq!(distribution["basis"], usage["basis"]);
        assert_eq!(distribution["total_estimated"], usage["used"]);
        if let Some(total) = baseline {
            assert_eq!(usage["used"], total);
        } else {
            assert!(usage["reason"].is_null());
            assert!(usage["used"].as_u64().unwrap() > 0);
        }
        let parts = distribution["parts"].as_array().unwrap();
        assert_eq!(
            parts
                .iter()
                .map(|part| part["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "system_prompt",
                "builtin_tools",
                "mcp_tools",
                "skills",
                "context"
            ]
        );
        let sum: u64 = parts
            .iter()
            .map(|part| part["tokens_estimated"].as_u64().unwrap())
            .sum();
        let unattributed = distribution["unattributed_tokens"].as_u64().unwrap();
        assert_eq!(distribution["total_estimated"], sum + unattributed);
        assert_eq!(distribution["complete"], true);
        if protocol == "openai-responses" {
            assert_eq!(request["include"], json!(["reasoning.encrypted_content"]));
            assert!(request["input"].as_array().unwrap().iter().all(|item| {
                item["type"] != "reasoning" && item.get("encrypted_content").is_none()
            }));
        }
    }
    let media_target = json!({"session_id": with_media, "agent_id": "m"});
    let current = server.ok("/v1/sessions/context", &bearer, media_target.clone());
    assert_eq!(current["rev"], media_rev);
    let wire = &current["wire"];
    let card = wire["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|card| card["media"].as_array().is_some_and(|items| !items.is_empty()))
        .unwrap();
    let media = card["media"].as_array().unwrap();
    assert_eq!(media.len(), 2);
    assert_eq!(media[0]["status"], "omitted");
    assert_eq!(media[0]["path"], "fixture/image.png");
    assert_eq!(media[1]["status"], "unsupported");
    assert!(media.iter().all(|item| {
        item["size"].is_null()
            && item["source_id"] == card["source_ids"][0]
            && item.as_object().unwrap().len() == 7
    }));
    assert!(wire["note"].as_str().unwrap().contains("Device"));
    let distribution = &wire["token_distribution"];
    assert_eq!(distribution["complete"], false);
    // CP-02 includes the admitted PNG's stored estimate without reading bytes.
    // The larger JPEG estimate must not enter this model's context accounting.
    let context_tokens = distribution["parts"].as_array().unwrap().iter()
        .find(|part| part["kind"] == "context").unwrap()["tokens_estimated"]
        .as_u64().unwrap();
    assert!((500_000..600_000).contains(&context_tokens));
    let request = wire["request"].to_string();
    assert!(!request.contains("fixture-device"));
    assert!(!request.contains("input_image"));
    assert!(!request.contains("could not be read"));
    assert_eq!(server.post("/v1/sessions/context", Some(&other), media_target).0, 400);
    assert_eq!(
        model_probe.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    for path in [
        "/sessions/hooks/diagnostics/read",
        timeline_route,
        "/v1/journal",
        "/v1/sessions/context",
        "/v1/sessions/context-entries",
    ] {
        assert_eq!(
            server.post(path, Some(&other), target.clone()),
            (
                400,
                json!({"error":"AGENT_NOT_FOUND","detail":"Session or agent is unavailable"})
            )
        );
    }
    assert_eq!(server.post("/v1/journal", None, target.clone()).0, 401);
    let mut invalid = target.clone();
    invalid["limit"] = json!(101);
    let (status, error) = server.post(timeline_route, Some(&bearer), invalid);
    assert_eq!(status, 400);
    assert_eq!(error["error"], "INVALID_ARGUMENT");
    let mut invalid = target;
    invalid["before_seq"] = json!(true);
    assert_eq!(server.post("/v1/journal", Some(&bearer), invalid).0, 400);
}

#[tokio::test]
async fn context_rejects_the_whole_oversized_json_including_background() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let server = FixtureEngine::start(directory.path());
    let target = |session: &Value| json!({"session_id": session["session_id"], "agent_id": "m"});
    let assert_too_large = |target: Value| {
        let (status, body) = server.post("/v1/sessions/context", Some(&bearer), target);
        assert_eq!(status, 400, "the complete JSON must fit the response budget");
        assert_eq!(body["error"], "CONTEXT_TOO_LARGE");
        assert!(body.get("entries").is_none());
        assert!(body.get("background_messages").is_none());
    };

    // Each portion fits separately: about 10 MiB of wire and 5 MiB each of
    // entries and background. Their combined encoding cannot fit in 16 MiB.
    let text = "x".repeat(3800);
    let configured = server.ok("/sessions/create", &bearer, json!({
        "request_id": "configured-background",
        "background_messages": vec![json!({"role": "user", "content": text}); 1300],
    }));
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute(
        "UPDATE view_agent SET config = ?2, config_seq = 1 WHERE session_id = ?1 AND agent_id = 'm'",
        rusqlite::params![configured["session_id"].as_str().unwrap(), json!({
            "model": {"name": "fixture-model", "provider": "openai-chat"},
        }).to_string()],
    ).unwrap();
    assert_too_large(target(&configured));

    // Escaped UTF-8 exceeds 16 MiB. Signed ordinary JSON still accepts it.
    let unconfigured = server.ok("/sessions/create", &bearer, json!({
        "request_id": "unconfigured-large-background",
        "background_messages": [{"role": "user", "content": "界\"".repeat(3_400_000)}],
    }));
    assert_too_large(target(&unconfigured));

    let small = server.ok("/sessions/create", &bearer, json!({
        "request_id": "small-background",
        "background_messages": [{"role": "user", "content": text}],
    }));
    let current = server.ok("/v1/sessions/context", &bearer, target(&small));
    assert_eq!(current["background_messages"][0]["content"], text);
    assert_eq!(current["background_messages"][1]["kind"], "injection_footer");
    assert_eq!(current["projection_status"], "no_effective_config");
    assert!(current.get("wire").is_none());
}

use pending_fixture_config::pending_config;

#[path = "../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;

// @scenario session-search@3be9d7c51b07602a
#[tokio::test]
async fn session_search_only_returns_scoped_public_messages() {
    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&directory.path().join("engine.db"), NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    for id in [OWNER, OTHER] { store.product_put(id, "fixture", &public).await.unwrap(); }
    let signer = SigningKey::new(key);
    let bearer = jwt(&signer, OWNER);
    let (session, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    let (other, _) = seed_run(&store, "anthropic-messages", "http://fixture.invalid", None, Value::Null).await;
    let server = FixtureEngine::start(directory.path());
    let path = "/sessions/search";
    let request = json!({"session_ids":[session,"missing"],"query":"REPLY"});
    let result = server.ok(path, &bearer, request.clone());
    let detail = server.ok("/sessions/timeline/read", &bearer, json!({"session_id":session,"run_id":"fixture-run"}));
    let answer = detail["items"].as_array().unwrap().iter().find(|i| i["kind"] == "assistant_message").unwrap();
    assert_eq!(result, json!({"hits":[{"session_id":session, "item_id":answer["item_id"], "run_id":"fixture-run",
        "kind":"assistant_message", "snippet":"fixture reply", "snippet_offset":8, "offset":8, "length":5}]}));
    assert_eq!(server.ok(path, &jwt(&signer, OTHER), request)["hits"], json!([]));
    assert_eq!(server.ok(path, &bearer, json!({"session_ids":[session],"query":SECRET}))["hits"], json!([]));
    let inputs = server.ok(path, &bearer, json!({"session_ids":[session,other],"query":"字"}));
    assert_eq!(inputs["hits"].as_array().unwrap().len(), 2);
    assert_eq!(inputs["hits"][0]["snippet"], "字".repeat(81));
    for invalid in [json!({"session_ids":[],"query":"a"}), json!({"session_ids":[session],"query":" "}),
        json!({"session_ids":[session,session],"query":"a"})] {
        assert_eq!(server.post(path, Some(&bearer), invalid).1["error"], "INVALID_ARGUMENT");
    }
}
// A committed card whose `work_format_version` is above what this Engine reads
// is a `JOURNAL_FORMAT_UNSUPPORTED` on every observe surface that decodes the
// card, never a missing result. `timeline/read` is already pinned on that path
// (`engine-store` tests); this pins the two other surfaces that reach the same
// decoder through a different Store read: `search` (`search_messages` ->
// `timeline_rows`, over the main agent's cards) and `subagents/read`
// (`session_subagents` -> `subagent_rows` -> `answer_card_preview`, over the
// finished child's own answer card, SA-04).
#[tokio::test]
async fn search_and_subagents_read_report_an_unsupported_card_format() {
    use rusqlite::{Connection, params};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public).await.unwrap();
    let bearer = jwt(&SigningKey::new(key), OWNER);
    let (session, _) = seed_run(&store, "openai-responses", "http://fixture.invalid", None, Value::Null).await;
    // The seeded Run leaves one model-content card on the main agent (`m`,
    // `card:5`). Give a finished child `c` the same card as its own answer, so
    // the directory read decodes that card as the child's answer preview.
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, step, kind, request_id, payload)
         SELECT product_id, session_id, 'c', seq, idx, entry_key, last_seq, rev, run_id, step, kind, request_id, payload
         FROM view_timeline WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'm' AND entry_key = 'card:5'",
        params![OWNER, session],
    ).unwrap();
    let columns: Vec<String> = db
        .prepare("SELECT name FROM pragma_table_info('view_agent')")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // The child is the main row with its own identity, the main agent as its
    // parent, a definition (a registered child always names one, SA-06), its
    // answer pointer at `card:5`, and the main-only columns cleared.
    let projected = columns
        .iter()
        .map(|name| match name.as_str() {
            "agent_id" => "'c'".to_owned(),
            "parent_agent_id" => "'m'".to_owned(),
            "parent_call_id" => "'call'".to_owned(),
            "definition_name" => "'fixture'".to_owned(),
            "answer_seq" => "5".to_owned(),
            "creation_request_id" | "creation_content_digest" | "journal_head" => "NULL".to_owned(),
            other => format!("\"{other}\""),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let inserted = db
        .execute(
            &format!(
                "INSERT INTO view_agent ({}) SELECT {projected} FROM view_agent \
                 WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'm'",
                columns.iter().map(|c| format!("\"{c}\"")).collect::<Vec<_>>().join(", ")
            ),
            params![OWNER, session],
        )
        .unwrap();
    assert_eq!(inserted, 1);
    let server = FixtureEngine::start(directory.path());
    let search = json!({"session_ids":[session],"query":"fixture"});
    let subagents = json!({"session_id":session});
    // Before the damage both surfaces answer from their card: the control that
    // makes the 500 below attributable to the format alone.
    assert_eq!(server.ok("/sessions/search", &bearer, search.clone())["hits"].as_array().unwrap().len(), 1);
    assert_eq!(server.ok("/sessions/subagents/read", &bearer, subagents.clone())["items"][0]["result_preview"], "fixture reply");
    for (route, body, agent) in [("/sessions/search", search, "m"), ("/sessions/subagents/read", subagents, "c")] {
        let damaged = db
            .execute(
                "UPDATE view_timeline SET payload = json_set(payload, '$.work_format_version', 999) \
                 WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND entry_key = 'card:5'",
                params![OWNER, session, agent],
            )
            .unwrap();
        assert_eq!(damaged, 1);
        let (status, error) = server.post(route, Some(&bearer), body);
        assert_eq!((status, error["error"].as_str()), (500, Some("JOURNAL_FORMAT_UNSUPPORTED")), "{route}: {error}");
    }
}

// @proves F-09 SK-01 SV-14
// @scenario initialize-background-messages@5cd82d03c85dd7c7
#[tokio::test]
async fn semantic_background_uses_one_authorized_snapshot_and_never_replays_tools() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "owner", &public).await.unwrap();
    store.product_put(OTHER, "other", &public).await.unwrap();
    let key = SigningKey::new(key);
    let bearer = jwt(&key, OWNER);
    let server = FixtureEngine::start(directory.path());
    let create = "/sessions/create";
    let source = server.ok(create, &bearer, json!({"request_id":"initial"}));
    let id = source["session_id"].as_str().unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    let append = |seq: i64, message: Value| {
        db.execute(
            "INSERT INTO view_context (product_id,session_id,agent_id,seq,idx,entry_key,last_seq,message)
            VALUES (?1,?2,'m',?3,0,?4,?3,?5)",
            rusqlite::params![OWNER, id, seq, format!("ctx:{seq}"), message.to_string()],
        )
        .unwrap();
    };
    append(
        2,
        json!({"role":"summary-info","content":"prior summary","covered_until":1}),
    );
    append(
        3,
        json!({"role":"user","content":"follow-up","mid_run":true,"metadata":{"mid_run":"opaque"},
        "attachments":[{"device_id":"files","path":"/notes"}]}),
    );
    append(
        4,
        json!({"role":"assistant","content":"checking","reasoning":"private thinking","tool_calls":[
        {"id":"finished","name":"Read","arguments":{"path":"private argument"}},
        {"id":"pending","name":"Edit"}]}),
    );
    append(
        5,
        json!({"role":"tool","tool_name":"Read","tool_call_id":"finished","outcome":"failed","content":"no file"}),
    );
    append(
        6,
        json!({"role":"system-reminder","kind":"model_init","content":"old environment"}),
    );
    let target = json!({"session_id":id,"agent_id":"m"});
    let source_context = server.ok("/v1/sessions/context", &bearer, target.clone());
    assert_eq!(source_context["entries"][1]["mid_run"], true);
    assert!(source_context["background_messages"][1].get("mid_run").is_none());
    assert_eq!(
        source_context["background_messages"][1]["metadata"]["mid_run"],
        "opaque"
    );
    let export = |session: &str, policy: &str| {
        server.ok(
            "/v1/sessions/context",
            &bearer,
            json!({"session_id":session,"agent_id":"m","background_only":true,"incomplete_tools":policy}),
        )
    };
    let complete = export(id, "complete");
    assert_eq!(complete["rev"], source_context["rev"]);
    assert_eq!(
        complete["background_messages"],
        source_context["background_messages"]
    );
    for field in ["wire", "entries", "system_messages", "projection_status"] {
        assert!(complete.get(field).is_none());
    }
    let tool_results = |response: &Value| {
        response["background_messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["role"] == "tool")
            .cloned()
            .collect::<Vec<_>>()
    };
    let results = tool_results(&complete);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["outcome"], "failed");
    assert_eq!(results[0]["content"], "no file");
    assert_eq!(results[1]["tool_call_id"], "pending");
    assert_eq!(results[1]["outcome"], "unknown");
    let preserve = export(id, "preserve");
    assert_eq!(
        tool_results(&preserve),
        [
            json!({"role":"tool","tool_name":"Read","tool_call_id":"finished","outcome":"failed","content":"no file"})
        ]
    );
    assert_eq!(
        preserve["background_messages"][2]["tool_calls"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let incomplete = server.post(
        create,
        Some(&bearer),
        json!({"request_id":"incomplete",
        "background_messages":preserve["background_messages"]}),
    );
    assert_eq!(incomplete.1["error"]["code"], "INVALID_BACKGROUND");
    let omit = export(id, "omit");
    assert_eq!(tool_results(&omit), results[..1]);
    assert_eq!(
        omit["background_messages"][2]["tool_calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    for (policy, background) in [("complete", &complete), ("omit", &omit)] {
        let receipt = server.ok(
            create,
            &bearer,
            json!({"request_id":format!("direct-{policy}"),
            "background_messages":background["background_messages"]}),
        );
        let again = export(receipt["session_id"].as_str().unwrap(), "complete");
        assert_eq!(again["background_messages"], background["background_messages"]);
        let native = server.ok(
            create,
            &bearer,
            json!({"request_id":format!("native-{policy}"),
            "inherit_context":{"session_id":id,"agent_id":"m","incomplete_tools":policy}}),
        );
        assert_eq!(
            export(native["session_id"].as_str().unwrap(), "complete")["background_messages"],
            again["background_messages"]
        );
    }
    assert_eq!(export(id, "preserve"), preserve);
    assert_eq!(
        server
            .post(
                "/v1/sessions/context",
                Some(&bearer),
                json!({"session_id":id,"agent_id":"m","incomplete_tools":"guess"})
            )
            .0,
        400
    );
    assert_eq!(server.post(create, Some(&bearer),
        json!({"request_id":"native-preserve","inherit_context":{"session_id":id,"agent_id":"m","incomplete_tools":"preserve"}})).1["error"]["code"],"INVALID_BACKGROUND");
    let request = json!({"request_id":"copy","inherit_context":target});
    assert_eq!(
        server.post(create, Some(&jwt(&key, OTHER)), request.clone()).0,
        400
    );
    let copy = server.ok(create, &bearer, request.clone());
    let read = |receipt: &Value| {
        server.ok(
            "/v1/sessions/context-entries",
            &bearer,
            json!({"session_id":receipt["session_id"],"agent_id":"m"}),
        )["entries"]
            .clone()
    };
    let first = read(&copy);
    let serialized = first.to_string();
    for kept in [
        "prior summary",
        "follow-up",
        "/notes",
        "checking",
        "Read",
        "failed",
        "no file",
        "Edit",
        "unknown",
    ] {
        assert!(serialized.contains(kept), "{kept}: {serialized}");
    }
    assert_eq!(first[2]["tool_calls"][0]["arguments"]["path"], "private argument");
    assert!(first[1].get("mid_run").is_none());
    for removed in ["private thinking", "old environment"] {
        assert!(!serialized.contains(removed), "{removed}: {serialized}");
    }
    append(7, json!({"role":"user","content":"later"}));
    assert_eq!(server.ok(create, &bearer, request.clone()), copy);
    assert_eq!(read(&copy), first);
    let mut changed = request.clone();
    changed["inherit_context"]["note"] = json!("different");
    assert_eq!(server.post(create, Some(&bearer), changed).0, 409);
    let mut fresh = request;
    fresh["request_id"] = json!("new-copy");
    assert!(
        read(&server.ok(create, &bearer, fresh))
            .to_string()
            .contains("later")
    );
    let simple = server.ok(create,&bearer,json!({"request_id":"simple","messages":[
        {"role":"user","content":"question"},{"role":"assistant","content":"answer"},{"role":"tool","content":"result"}
    ]}));
    let entries = read(&simple);
    assert!(entries.to_string().contains("result"));
    assert!(
        entries
            .as_array()
            .unwrap()
            .iter()
            .all(|message| message["role"] != "tool")
    );
    let with_metadata =
        json!({"request_id":"spoof","inherit_context":target,"metadata":{"source_anchor":{}}});
    assert_eq!(server.post(create, Some(&bearer), with_metadata).0, 400);
    for invalid in [
        json!({"request_id":"bad","messages":[],"inherit_context":target}),
        json!({"request_id":"bad","messages":[],"background_messages":[]}),
        json!({"request_id":"bad","messages":[{"role":"system","content":"no"}]}),
        json!({"request_id":"bad","messages":[{"role":"user","content":"no","mid_run":true}]}),
    ] {
        assert_eq!(server.post(create, Some(&bearer), invalid).0, 400);
    }
}
