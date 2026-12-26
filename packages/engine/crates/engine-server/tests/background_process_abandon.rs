//! Product abandonment through the Engine and a loopback Device.

// @proves BP-05 BP-11 SK-06
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

// File-level evidence requires every declared test to execute.
#[cfg(target_os = "macos")]
#[path = "background_process_abandon/macos.rs"]
mod macos;

use std::{fs, path::Path, process::Stdio, time::{Duration, UNIX_EPOCH}};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use reqwest::{Client, StatusCode};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{RsaPrivateKey, pkcs1v15::SigningKey, pkcs8::DecodePrivateKey, signature::{SignatureEncoding, Signer}};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::oneshot,
    time::timeout,
};

const BUDGET: Duration = Duration::from_secs(15);
const MAIN: &str = "main";
const OWNER: &str = "process-owner-fixture";
const FOREIGN: &str = "process-foreign-fixture";
const ALIAS: &str = "fixture-device-ref";
const DEVICE: &str = "fixture-stable-device";
const RUNTIME: &str = "fixture-original-runtime";
const PROCESS: &str = "fixture-process";
const CALL: &str = "fixture/original/run/call";
const NOTE: &str = "保留这条归档清单说明";
const TOKEN: &str = "synthetic-loopback-device-token";
const ABANDON: &str = "/v1/sessions/processes/abandon";

struct Engine {
    child: Child,
    client: Client,
    origin: String,
}

impl Engine {
    async fn start(directory: &Path, master: &[u8; 32], local_runtime: Option<Value>) -> Self {
        let config = directory.join("engine.json");
        let mut server = json!({"deployment_mode":"single", "host":"127.0.0.1", "port":0,
            "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
            "local_devices":"deny", "master_keys":{"active":"fixture", "keys":[{
                "kid":"fixture", "key":"${BP_FIXTURE_MASTER}",
            }]}});
        if let Some(local_runtime) = local_runtime {
            server["local_devices"] = json!("allow");
            server["local_runtime"] = local_runtime;
        }
        fs::write(&config, json!({
            "server":server,
            "components": {"store":{"type":"sqlite", "config":{"path":"engine.db"}},
                "message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true}}).to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .current_dir(directory).env_clear().envs(fixture_environment::system_environment()).env("BP_FIXTURE_MASTER", STANDARD.encode(master))
            .arg("--config").arg(config).arg("--parent-control")
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
            .kill_on_drop(true).spawn().unwrap();
        let mut announcement = String::new();
        timeout(BUDGET, BufReader::new(child.stdout.take().unwrap()).read_line(&mut announcement))
            .await.unwrap().unwrap();
        let origin = announcement.trim_end().strip_prefix("Engine started: ").unwrap().to_owned();
        let client = Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
        Self { child, client, origin }
    }

    async fn request(&self, path: &str, bearer: Option<&str>, body: Value) -> (StatusCode, Value) {
        let mut request = self.client.post(format!("{}{path}", self.origin)).json(&body);
        if let Some(bearer) = bearer {
            request = request.bearer_auth(bearer);
        }
        let reply = request.send().await.unwrap();
        (reply.status(), reply.json().await.unwrap())
    }

    async fn product(&self, id: &str) -> SigningKey<Sha256> {
        let (status, body) = self.request("/v1/products", None, json!({"product_id":id,"name":"fixture"})).await;
        assert_eq!(status, StatusCode::OK);
        let key = RsaPrivateKey::from_pkcs8_pem(body["private_key_pem"].as_str().unwrap()).unwrap();
        SigningKey::new(key)
    }

    async fn stop(mut self) {
        self.child.stdin.take().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(BUDGET, self.child.wait()).await.unwrap().unwrap().success());
    }
}

fn jwt(product: &str, key: &SigningKey<Sha256>, generation: &str) -> String {
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":product, "aud":"anywhere-engine", "iat":now, "exp":now + 120,
        "product_auth_version":generation, "product_key_version":"1",
    }).to_string());
    let input = format!("{head}.{claims}");
    let signature = URL_SAFE_NO_PAD.encode(key.sign(input.as_bytes()).to_bytes());
    format!("{input}.{signature}")
}

fn sealed_token(master: &[u8; 32]) -> Value {
    let nonce = rand::random::<[u8; 12]>();
    let mut ciphertext = serde_json::to_vec(TOKEN).unwrap();
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM, master).unwrap())
        .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(b"fixture"), &mut ciphertext)
        .unwrap();
    json!({"$secret": {"kid":"fixture", "nonce":URL_SAFE_NO_PAD.encode(nonce),
        "ct":URL_SAFE_NO_PAD.encode(ciphertext)}})
}

fn seed_registered(db: &mut Connection, session: &str, port: u16, master: &[u8; 32]) {
    let config = json!({
        "devices":{"list":[{"id":ALIAS,"type":"http","device_id":DEVICE,"root":"/fixture",
            "base_url":format!("http://127.0.0.1:{port}"),"token":sealed_token(master)}]},
        "workspaces":{"active":"fixture-workspace","list":[{
            "id":"fixture-workspace","device":ALIAS,"path":"/fixture/workspace",
        }]},
    });
    let principal = json!({"product_id":OWNER,"product_auth_version":"1","product_key_version":"1"});
    let tx = db.transaction().unwrap();
    assert_eq!(tx.execute(
        "UPDATE view_agent SET config_seq = 1, config = ?1, source_principal = ?2
         WHERE session_id = ?3 AND agent_id = ?4",
        params![config.to_string(), principal.to_string(), session, MAIN],
    ).unwrap(), 1);
    tx.execute(
        "INSERT INTO background_process (session_id,agent_id,process_id,call_id,device_id,
            stable_device_id,runtime_instance_id,workspace_id,note,registered_at,product_id)
         VALUES (?1,?2,?3,?4,?5,?6,?7,'fixture-workspace',?8,unixepoch('subsec'),?9)",
        params![session, MAIN, PROCESS, CALL, ALIAS, DEVICE, RUNTIME, NOTE, OWNER],
    ).unwrap();
    tx.execute(
        "INSERT INTO view_process_directory
            (product_id, session_id, agent_id, process_id, device_id, call_id, stable_device_id,
             runtime_instance_id, workspace_id, note, start_seq, registered_at, registered, rev)
         SELECT product_id, session_id, agent_id, process_id, device_id, call_id, stable_device_id,
                runtime_instance_id, workspace_id, note, 2, registered_at, 1, 1
         FROM background_process WHERE product_id = ?1 AND session_id = ?2",
        params![OWNER, session],
    ).unwrap();
    tx.execute(
        "UPDATE view_agent SET process_directory_rev = 1 WHERE product_id = ?1 AND session_id = ?2",
        params![OWNER, session],
    ).unwrap();
    tx.commit().unwrap();
}

async fn directory_event(response: &mut reqwest::Response, event: &str) -> Value {
    directory_event_with_size(response, event).await.0
}

async fn directory_event_with_size(response: &mut reqwest::Response, event: &str) -> (Value, usize) {
    let mut pending = Vec::new();
    timeout(BUDGET, async {
        loop {
            let bytes = response.chunk().await.unwrap().expect("directory observation ended early");
            pending.extend_from_slice(&bytes);
            while let Some(end) = pending.windows(2).position(|bytes| bytes == b"\n\n") {
                let frame: Vec<_> = pending.drain(..end + 2).collect();
                let text = std::str::from_utf8(&frame).unwrap();
                let mut lines = text.lines();
                if lines.next().and_then(|line| line.strip_prefix("event: ")) == Some(event) {
                    let data = lines.next().unwrap().strip_prefix("data: ").unwrap();
                    return (serde_json::from_str(data).unwrap(), data.len());
                }
            }
        }
    }).await.expect("directory observation did not deliver the expected event")
}

// @scenario engine-no-resource-catalog@c13c2b66c1a1deae
// @scenario process-late-and-repeat@aad99e5be4fc7a99
// @scenario process-outcome-abandon-identity@0344c28955f5bcd7
#[tokio::test]
async fn product_abandon_cancels_the_inflight_device_observation_and_is_idempotent() {
    let directory = tempfile::tempdir().unwrap();
    let master = rand::random::<[u8; 32]>();
    let engine = Engine::start(directory.path(), &master, None).await;
    let owner_key = engine.product(OWNER).await;
    let foreign_key = engine.product(FOREIGN).await;
    let owner = jwt(OWNER, &owner_key, "1");
    let foreign = jwt(FOREIGN, &foreign_key, "1");
    let stale = jwt(OWNER, &owner_key, "2");
    let (status, opened) = engine.request("/sessions/create", Some(&owner),
        json!({"request_id":"fixture-open", "main_agent_id":MAIN})).await;
    assert_eq!(status, StatusCode::OK);
    let session = opened["session_id"].as_str().unwrap();
    engine.stop().await;
    let mut db = Connection::open(directory.path().join("engine.db")).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    seed_registered(&mut db, session, listener.local_addr().unwrap().port(), &master);
    let (waiting, wait_started) = oneshot::channel();
    let device = tokio::spawn(observe_fixture(listener, session.to_owned(), waiting));
    let engine = Engine::start(directory.path(), &master, None).await;
    timeout(BUDGET, wait_started).await.unwrap().unwrap();
    let (status, directory_opening) = engine.request("/v1/sessions/processes/directory", Some(&owner),
        json!({"session_id":session})).await;
    assert_eq!(status, StatusCode::OK);
    let cursor = directory_opening["observation_cursor"].as_str().unwrap();
    let open_stream = || engine.client
        .post(format!("{}/v1/sessions/processes/directory/updates", engine.origin))
        .bearer_auth(&owner)
        .json(&json!({"session_id":session,"observation_cursor":cursor}))
        .send();
    let mut observation = open_stream().await.unwrap();
    assert_eq!(observation.status(), StatusCode::OK);
    let (status, refusal) = engine.request("/sessions/archive", Some(&owner), json!({
        "session_id": session, "request_id": "archive-with-process",
    })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refusal["error"]["code"], "ARCHIVE_BLOCKED");
    assert_eq!(refusal["error"]["details"], json!({
        "activity": "idle", "pending_block_count": 0, "queued_input_count": 0,
    }));
    let processes: Vec<_> = directory_opening["registered"]["entries"].as_array().unwrap().iter()
        .map(|entry| json!({"agent_id": entry["agent_id"], "process_id": entry["process_id"], "note": entry["note"]}))
        .collect();
    assert_eq!(processes, [json!({"agent_id":MAIN,"process_id":PROCESS,"note":NOTE})]);
    let payload = json!({"session_id":session,"processes":processes});
    let counts = || -> (i64, i64, i64) {
        db.query_row("SELECT (SELECT count(*) FROM background_process WHERE session_id = ?1),
                             (SELECT count(*) FROM journal WHERE session_id = ?1),
                             (SELECT count(*) FROM inbox WHERE session_id = ?1)", [session],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap()
    };
    let before = counts();
    assert_eq!(before.0, 1);
    assert_eq!(before.2, 0);
    for (token, expected) in [(Some(stale.as_str()), StatusCode::UNAUTHORIZED),
        (Some(foreign.as_str()), StatusCode::BAD_REQUEST), (None, StatusCode::UNAUTHORIZED)] {
        let (status, reply) = engine.request(ABANDON, token, payload.clone()).await;
        assert_eq!(status, expected, "{}", reply["error"]);
        assert_eq!(counts(), before);
    }
    assert!(!device.is_finished(), "denied abandonment must keep the observation open");
    let (status, first) = engine.request(ABANDON, Some(&owner), payload.clone()).await;
    assert_eq!(status, StatusCode::OK, "{}", first["error"]);
    assert_eq!(first["status"], "abandoned");
    assert_eq!(first["abandoned"], json!([{"agent_id":MAIN,"process_id":PROCESS}]));
    let changed = directory_event(&mut observation, "changes").await;
    assert_eq!(changed["entries"].as_array().unwrap().len(), 1);
    assert_eq!(changed["entries"][0]["call_id"], CALL);
    assert_eq!(changed["entries"][0]["registered"], false);
    assert_eq!(changed["entries"][0]["state"], "unknown");
    drop(observation);
    let mut resumed = open_stream().await.unwrap();
    assert_eq!(directory_event(&mut resumed, "changes").await, changed);
    // Cancellation must close the outstanding HTTP exchange before its 30 s long-poll budget.
    timeout(Duration::from_secs(3), device).await.unwrap().unwrap();
    let (status, replay) = engine.request(ABANDON, Some(&owner), payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first, replay);
    assert_eq!(counts(), (0, before.1, 0));
    db.execute("UPDATE products SET product_auth_version = 2 WHERE id = ?1", [OWNER]).unwrap();
    assert_eq!(directory_event(&mut resumed, "closed").await, json!({"reason":"authorization_revoked"}));
    assert!(resumed.chunk().await.unwrap().is_none());
    engine.stop().await;
}

async fn observe_fixture(listener: TcpListener, session: String, waiting: oneshot::Sender<()>) {
    let contract: Value = serde_json::from_str(include_str!("../../../../device-protocol/contracts/manifest.json")).unwrap();
    let identity = json!({"protocol_version":contract["protocol_version"],"device_id":DEVICE,"runtime_instance_id":RUNTIME,
        });
    let mut waiting = Some(waiting);
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (path, bearer, command) = read_request(&mut socket).await;
        if path == "/v1/device/identity" {
            assert!(bearer.is_none());
            send(&mut socket, &identity).await.unwrap();
            continue;
        }
        assert_eq!(path, "/v1/device");
        assert_eq!(bearer.as_deref(), Some("Bearer synthetic-loopback-device-token"));
        let authorization = &command["authorization"]["auth_context"];
        assert_eq!(authorization["kind"], "agent_session");
        assert_eq!(authorization["session_id"], session);
        assert_eq!(authorization["agent_id"], MAIN);
        assert_eq!(authorization["product_id"], OWNER);
        let reply = match command["operation"].as_str().unwrap() {
            "capabilities" => {
                let mut facts = identity.clone();
                facts.as_object_mut().unwrap().extend(json!({
                    "os":"posix", "request_dedupe":false, "directories":{},
                    "directory_status":{"home":"missing","tmp":"missing","desktop":"missing",
                        "downloads":"missing","documents":"missing","pictures":"missing",
                        "music":"missing","movies":"missing"},
                    "scan_no_follow_symlinks":true,
                    "admission_clock":{"domain":"device_runtime_monotonic", "clock_id":"fixture-clock",
                        "sample_id":"fixture-sample", "runtime_instance_id":RUNTIME,
                        "probe_request_id":command["request_id"], "device_sent_at":"2030-01-01T00:00:00Z",
                        "sample_expires_at":"2030-01-01T00:05:00Z", "precision_ms":1,
                        "max_rate_error_ppm":1000,"default_admission_horizon_ms":30000,
                        "max_admission_horizon_ms":300000},
                }).as_object().unwrap().clone());
                facts
            }
            "process.status" => {
                assert_eq!(command["params"], json!({"process_id":PROCESS,"original_device_id":DEVICE,
                    "original_runtime_instance_id":RUNTIME}));
                json!({"process_id":PROCESS,"state":"running","next_offset":0})
            }
            "process.log" => {
                assert_eq!(command["params"]["process_id"], PROCESS);
                assert!((29_000..=30_000).contains(&command["params"]["wait_ms"].as_u64().unwrap()));
                waiting.take().unwrap().send(()).unwrap();
                let mut byte = [0];
                assert_eq!(socket.read(&mut byte).await.unwrap(), 0, "Engine must cancel its HTTP await");
                let late = json!({"process_id":PROCESS,"mode":"snapshot","base_offset":0,
                    "next_offset":0,"data_b64":"","exited":true});
                let _ = send(&mut socket, &envelope(&command, late)).await;
                return;
            }
            other => panic!("unexpected process observation {other}"),
        };
        send(&mut socket, &envelope(&command, reply)).await.unwrap();
    }
}

async fn read_request(socket: &mut TcpStream) -> (String, Option<String>, Value) {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
    let path = line.split_ascii_whitespace().nth(1).unwrap().to_owned();
    let mut length = 0;
    let mut bearer = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" { break; }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") { length = value.trim().parse().unwrap(); }
        if name.eq_ignore_ascii_case("authorization") { bearer = Some(value.trim().to_owned()); }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.unwrap();
    let command = if body.is_empty() { Value::Null } else { serde_json::from_slice(&body).unwrap() };
    (path, bearer, command)
}

fn envelope(command: &Value, result: Value) -> Value {
    let copy = |object: &Value, fields: &[&str]| -> Value {
        Value::Object(fields.iter().map(|key| ((*key).to_owned(), object[*key].clone())).collect())
    };
    let mut projection = copy(command, &["protocol_version","device_id","runtime_instance_id","request_id",
        "operation","params","admission_clock_id","admission_sample_id","admission_deadline_at"]);
    projection["auth_identity"] = copy(&command["authorization"]["auth_context"],
        &["kind","product_id","session_id","agent_id","authorization_context_id"]);
    projection.sort_all_objects();
    let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(&projection).unwrap()));
    json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,"request_id":command["request_id"],
        "operation":command["operation"],"request_fingerprint":fingerprint,"state":"completed",
        "result_certainty":"known","result":result})
}

async fn send(socket: &mut TcpStream, body: &Value) -> std::io::Result<()> {
    let body = body.to_string();
    let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len());
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}
