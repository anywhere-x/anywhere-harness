#![cfg(any(target_os = "macos", target_os = "linux"))]

//! Device → Rust Engine over the real device HTTP protocol: the certainty of a Bash call.
//!
//! One chain, one authentication, one host authorization. A real `anywhere-engine` process
//! talks to a real Rust Device process (`anywhere-device http`, the shipped producer). The
//! scripted model asks for one Bash command that runs with no policy (`apply_sandbox: false`),
//! and the journal's `tool.ended` row is the evidence.
//!
//!   allow    — the host permits unsandboxed execution: the command runs and ends `completed`.
//!   forbid   — the host forbids it: the Device refuses before any spawn, and the refusal ends
//!              `failed` with its own code and `not_executed` — never `RESULT_UNKNOWN`.
//!   drop     — the same refusal, but the reply is cut from the wire: no trusted receipt, so
//!              `interrupted` / `RESULT_UNKNOWN`, and nothing is re-sent.
//!   corrupt  — the same refusal, but the reply body is invalid JSON: `interrupted` /
//!              `RESULT_UNKNOWN`, and nothing is re-sent.
//!
//! EX-04, DV-34. The Rust Device is spawned by this fixture from the build under test
//! (`ANYWHERE_TEST_DEVICE_BIN`); it is the same shipped producer on every mode, so every
//! receipt is produced by the real Device. `drop` and `corrupt` put a test-only TCP proxy
//! (`node_device_receipt/proxy.mjs`) in front of that listener and damage only the transport
//! of the `exec` reply, keeping the producer real and the fault on the wire. The proxy runs
//! no Device of its own: no Node Device is started anywhere on this path.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

use std::{
    fs,
    io::Write as _,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use http_body_util::{BodyExt, Full};
use hyper::{Response, body::Bytes, server::conn::http1, service::service_fn};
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
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt},
    net::TcpListener,
    process::{Child, Command},
    sync::Mutex,
    task::JoinHandle,
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

const PRODUCT: &str = "rust-device-receipt-fixture";
const DEVICE_ID: &str = "rust-receipt-device";
const DEVICE_REF: &str = "device";
/// The one bearer the Device verifies. Only its SHA-256 digest ever reaches disk.
const CREDENTIAL: &str = "rust-device-receipt-fixture-bearer";
const DEADLINE: Duration = Duration::from_secs(35);
/// The one command every mode asks for. It writes a marker so a run is provable on disk.
const COMMAND: &str = "printf ran > receipt-marker.txt";

struct Engine {
    child: Child,
    endpoint: String,
    client: Client,
    token: String,
    transport: RsaPublicKey,
    database: Connection,
}

impl Engine {
    async fn start(root: &Path) -> Self {
        std::fs::create_dir_all(root).unwrap();
        let config = root.join("engine.json");
        let database = root.join("engine.db");
        // The `$enc` envelope's master key: 32 random bytes, standard base64 (CF-17).
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        std::fs::write(
            &config,
            json!({
                "server": {
                    "deployment_mode": "single", "host": "127.0.0.1", "port": 0,
                    "local_devices": "deny",
                    "transport_key": fixture_transport_key::TRANSPORT_KEY_PEM,
                    "master_keys": {"active": "fixture",
                        "keys": [{"kid": "fixture", "key": master.as_str()}]}
                },
                "components": {
                    "store": {"type": "sqlite", "config": {"path": database}},
                    "message_bus": {"type": "in_process"}
                },
                "auth": {"allow_product_registration": true}
            })
            .to_string(),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear()
            .current_dir(root)
            .arg("--config")
            .arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut line = String::new();
        assert!(
            timeout(
                DEADLINE,
                tokio::io::BufReader::new(child.stdout.take().unwrap()).read_line(&mut line)
            )
            .await
            .unwrap()
            .unwrap()
                > 0
        );
        let endpoint = line
            .trim_end()
            .strip_prefix("Engine started: ")
            .unwrap()
            .to_owned();
        let client = Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .timeout(DEADLINE)
            .build()
            .unwrap();
        // One product registration. The JWT below is the authentication the Device call carries.
        let registration = client
            .post(format!("{endpoint}/v1/products"))
            .json(&json!({"product_id": PRODUCT, "name": "Rust Device receipt fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let private =
            RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap())
                .unwrap();
        let transport = RsaPublicKey::from_public_key_pem(
            registration["transport_public_key_pem"].as_str().unwrap(),
        )
        .unwrap();
        let token = jwt(PRODUCT, private);
        let database =
            Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self {
            child,
            endpoint,
            client,
            token,
            transport,
            database,
        }
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        self.client
            .post(format!("{}{path}", self.endpoint))
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    /// Seal the Device credential with the Engine's transport key (`$enc`, CF-17).
    fn sealed_credential(&self) -> Value {
        const MAGIC: &[u8] = b"AH2\0";
        let session_key = Zeroizing::new(rand::random::<[u8; 32]>());
        let nonce = rand::random::<[u8; 12]>();
        let wrapped = self
            .transport
            .encrypt(&mut OsRng, Oaep::new::<Sha256>(), session_key.as_slice())
            .unwrap();
        let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, session_key.as_slice()).unwrap());
        let mut ciphertext = Zeroizing::new(CREDENTIAL.as_bytes().to_vec());
        aes.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(MAGIC),
            &mut *ciphertext,
        )
        .unwrap();
        let mut wire = MAGIC.to_vec();
        wire.extend(wrapped);
        wire.extend(nonce);
        wire.extend(ciphertext.iter());
        json!({"$enc": URL_SAFE_NO_PAD.encode(wire)})
    }

    fn finished_runs(&self, session: &str) -> i64 {
        self.database
            .query_row(
                "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.ended'",
                [session],
                |row| row.get(0),
            )
            .unwrap()
    }

    async fn stop(mut self) {
        if let Some(mut stdin) = self.child.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n").await;
        }
        assert!(
            timeout(DEADLINE, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

fn jwt(product: &str, private: RsaPrivateKey) -> String {
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss": product, "aud": "anywhere-engine", "iat": now, "exp": now + 300,
            "product_auth_version": "1", "product_key_version": "1",
        })
        .to_string(),
    );
    let input = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(private).sign(input.as_bytes());
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

/// A scripted Responses model: one Bash call on the first turn, plain text afterwards.
struct Model {
    endpoint: String,
    seen: Arc<Mutex<Vec<Value>>>,
    serving: JoinHandle<()>,
}

impl Model {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let collected = seen.clone();
        let serving = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let collected = collected.clone();
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let collected = collected.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let body = request.into_body().collect().await?.to_bytes();
                        let turn = {
                            let mut requests = collected.lock().await;
                            requests.push(serde_json::from_slice(&body).unwrap());
                            requests.len()
                        };
                        let mut stream = String::new();
                        if turn == 1 {
                            stream.push_str(&event(
                                "response.output_item.done",
                                json!({"output_index": 0, "item": {
                                    "type": "function_call", "call_id": "bash-once",
                                    "name": "Bash", "arguments": json!({"command": COMMAND}).to_string()
                                }}),
                            ));
                        } else {
                            stream.push_str(&event(
                                "response.output_text.delta",
                                json!({"delta": "Fixture done"}),
                            ));
                        }
                        stream.push_str(&event(
                            "response.completed",
                            json!({"response": {"status": "completed"}}),
                        ));
                        Ok::<_, hyper::Error>(
                            Response::builder()
                                .header("content-type", "text/event-stream")
                                .body(Full::new(Bytes::from(stream)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            }
        });
        Self {
            endpoint,
            seen,
            serving,
        }
    }

    /// The tool result the model was shown for the Bash call, if it got one.
    async fn bash_output(&self) -> Option<String> {
        let requests = self.seen.lock().await;
        requests.iter().skip(1).find_map(|request| {
            request["input"]
                .as_array()?
                .iter()
                .find(|item| {
                    item["type"] == "function_call_output" && item["call_id"] == "bash-once"
                })
                .and_then(|item| item["output"].as_str())
                .map(str::to_owned)
        })
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

/// A real Rust Device process (`anywhere-device http`) started from the build under test,
/// the way a supervisor runs it. `drop` and `corrupt` front it with the test-only TCP proxy.
struct Device {
    child: Child,
    /// The process that owns the listening socket: the Device itself, or the proxy.
    owner: Option<Child>,
    base_url: String,
    root: PathBuf,
}

impl Device {
    async fn start(mode: &str, directory: &Path) -> Self {
        let root = directory.canonicalize().unwrap();
        // Only the digest of the bearer is written, in an owner-private file (the
        // Device refuses any other shape). The marker the command writes lands here too.
        let credential = directory.join("device-credential.sha256");
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&credential)
            .unwrap()
            .write_all(format!("{:x}\n", Sha256::digest(CREDENTIAL.as_bytes())).as_bytes())
            .unwrap();
        // The host's whole launch authority: `allow` puts unsandboxed launches in scope,
        // every other mode keeps them out. The profile must still name a Run
        // the Device can serve: a Run serves STDIO MCP by itself (DV-02).
        let profile = directory.join("device-run.profile");
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&profile)
            .unwrap()
            .write_all(
                json!({
                    "allow_unsandboxed": mode == "allow",
                    "stdio_cwd": root,
                })
                .to_string()
                .as_bytes(),
            )
            .unwrap();
        let binary = std::env::var("ANYWHERE_TEST_DEVICE_BIN")
            .expect("point ANYWHERE_TEST_DEVICE_BIN at the anywhere-device build under test");
        let mut child = Command::new(&binary)
            .arg("http")
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--device-id")
            .arg(DEVICE_ID)
            .arg("--credential-sha256-file")
            .arg(&credential)
            .arg("--run-profile-file")
            .arg(&profile)
            .env_clear()
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap_or_else(|error| panic!("the Device binary {binary:?} starts: {error}"));
        let mut line = String::new();
        assert!(
            timeout(
                DEADLINE,
                tokio::io::BufReader::new(child.stdout.take().unwrap()).read_line(&mut line)
            )
            .await
            .unwrap()
            .unwrap()
                > 0,
            "the Device announced its listener"
        );
        let announced: Value = serde_json::from_str(line.trim_end()).unwrap();
        assert_eq!(announced["type"], "listening", "{announced}");
        let address = announced["address"].as_str().unwrap();
        let mut device = Self {
            child,
            owner: None,
            base_url: format!("http://{address}"),
            root,
        };
        if matches!(mode, "drop" | "corrupt") {
            // The fault lives on the wire, in front of the real producer. The proxy is a
            // test-only Node script; it runs no Device and imports no Device build output.
            let node = std::env::var("ANYWHERE_TEST_NODE").unwrap_or_else(|_| "node".into());
            let mut proxy = Command::new(node)
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/node_device_receipt/proxy.mjs"
                ))
                .arg(mode)
                .arg(address)
                .env_remove("NODE_OPTIONS")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut announced = String::new();
            assert!(
                timeout(
                    DEADLINE,
                    tokio::io::BufReader::new(proxy.stdout.take().unwrap())
                        .read_line(&mut announced)
                )
                .await
                .unwrap()
                .unwrap()
                    > 0
            );
            let announced: Value = serde_json::from_str(announced.trim_end()).unwrap();
            device.base_url = announced["base_url"].as_str().unwrap().to_owned();
            device.owner = Some(proxy);
        }
        device
    }

    async fn stop(mut self) {
        // The proxy goes first (stdin close), then the Device.
        if let Some(mut proxy) = self.owner.take() {
            drop(proxy.stdin.take());
            let _ = timeout(DEADLINE, proxy.wait()).await;
        }
        // SIGTERM is the supervisor's stop; `kill_on_drop` is only the safety net.
        let _ = self.child.start_kill();
        let _ = timeout(DEADLINE, self.child.wait()).await;
    }
}

fn event(kind: &str, mut value: Value) -> String {
    value["type"] = json!(kind);
    format!("event: {kind}\ndata: {value}\n\n")
}

async fn until<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fixture did not reach expected state"
        );
        // 10 ms: an in-process SQLite query (the tiering in AGENTS.md). The
        // 50 ms tier is for an HTTP round trip, which this poll never makes.
        sleep(Duration::from_millis(10)).await;
    }
}

/// Every `tool.ended` row of the one session, in order.
fn endings(database: &Connection, session: &str) -> Vec<Value> {
    let mut statement = database
        .prepare("SELECT content FROM journal WHERE session_id = ?1 AND type = 'tool.ended' ORDER BY seq")
        .unwrap();
    statement
        .query_map([session], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect()
}

fn dispatches(database: &Connection, session: &str) -> i64 {
    database
        .query_row(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'tool.dispatched'",
            [session],
            |row| row.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn a_device_bash_ends_with_the_certainty_its_producer_declares() {
    // (mode, expected outcome, expected error code, expected certainty, marker written?)
    let cases: [(&str, &str, Option<&str>, Option<&str>, bool); 4] = [
        ("allow", "completed", None, None, true),
        (
            "forbid",
            "failed",
            Some("PERMISSION_DENIED"),
            Some("not_executed"),
            false,
        ),
        (
            "drop",
            "interrupted",
            Some("RESULT_UNKNOWN"),
            Some("unknown"),
            false,
        ),
        (
            "corrupt",
            "interrupted",
            Some("RESULT_UNKNOWN"),
            Some("unknown"),
            false,
        ),
    ];
    for (mode, outcome, code, certainty, marker) in cases {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let device = Device::start(mode, root).await;
        let engine = Engine::start(&root.join("engine")).await;
        let model = Model::start().await;
        let created = engine
            .post(
                "/sessions/create",
                json!({"main_agent_id": "m", "request_id": format!("{mode}-session")}),
            )
            .await;
        let session = created["session_id"].as_str().unwrap().to_owned();
        let request_id = format!("{mode}-message");
        let receipt = engine
            .post(
                "/sessions/inputs/submit",
                json!({"session_id": session, "request_id": request_id,
                    "input": {"kind": "message", "text": "Run the fixture command."}, "config": {
                        "agent": {"model_policy": {"model_id": "fixture"}, "tools": ["Bash"]},
                        "models": [{"id": "fixture", "name": "fixture-model", "provider": "openai-responses",
                            "base_url": model.endpoint, "max_retries": 0,
                            "context_window_tokens": 32768, "max_tokens": 1024,
                            "input_types": ["text/plain"]}],
                        // The same product authentication reaches the Rust Device over HTTP.
                        "devices": {"list": [{"id": DEVICE_REF, "device_id": DEVICE_ID, "type": "http",
                            "root": device.root, "base_url": device.base_url,
                            "token": engine.sealed_credential()}]},
                        "workspaces": {"active": "current", "list": [{"id": "current",
                            "path": device.root, "device": DEVICE_REF}]},
                        // No policy: the command goes out with apply_sandbox=false (full access,
                        // unattended). The Device's own host scope then decides.
                        "permission": {"preset": "full_access_auto"}
                    }}),
            )
            .await;
        assert_eq!(receipt, json!({"request_id": request_id, "status": "accepted"}), "{mode}");
        let session_for_wait = session.clone();
        let rows = until(|| {
            (engine.finished_runs(&session_for_wait) > 0)
                .then(|| endings(&engine.database, &session_for_wait))
        })
        .await;
        let marker_path = Path::new(&device.root).join("receipt-marker.txt");
        assert_eq!(
            marker_path.exists(),
            marker,
            "{mode}: the marker on disk says whether the command ran"
        );
        assert_eq!(
            rows.len(),
            1,
            "{mode}: one Bash call, one tool.ended: {rows:?}"
        );
        let ended = &rows[0];
        assert_eq!(ended["outcome"], outcome, "{mode}: {ended}");
        match outcome {
            // A verified refusal ends as a plain failure: the code rides on the tool message
            // (`metadata.code`), and there is no top-level `error` object on this path.
            "failed" => {
                let code = code.expect("a failure carries its code");
                assert_eq!(ended["message"]["outcome"], "failed", "{mode}: {ended}");
                assert_eq!(
                    ended["message"]["metadata"]["code"], code,
                    "{mode}: {ended}"
                );
                assert!(ended["message"]["is_error"].as_bool().unwrap(), "{mode}");
                assert!(
                    ended.get("error").is_none(),
                    "{mode}: a verified refusal is not an interruption: {ended}"
                );
                assert_eq!(ended["interruption"], Value::Null, "{mode}: {ended}");
            }
            // No trusted receipt: EX-04's full declaration, and the model is told to verify.
            "interrupted" => {
                let code = code.expect("an interruption carries RESULT_UNKNOWN");
                let certainty = certainty.expect("an interruption declares its certainty");
                assert_eq!(ended["interruption"], "unknown", "{mode}: {ended}");
                let error = &ended["error"];
                assert_eq!(error["code"], code, "{mode}: {ended}");
                assert_eq!(error["dispatch_stage"], "sent", "{mode}: {ended}");
                assert_eq!(error["result_certainty"], certainty, "{mode}: {ended}");
                assert!(
                    error["detail"]
                        .as_str()
                        .unwrap()
                        .contains("may have executed"),
                    "{mode}: {ended}"
                );
                assert_eq!(
                    ended["message"]["outcome"], "interrupted",
                    "{mode}: {ended}"
                );
            }
            _ => {
                assert!(ended.get("error").is_none(), "{mode}: {ended}");
                assert_eq!(ended["message"]["outcome"], "completed", "{mode}: {ended}");
            }
        }
        // Never re-sent: exactly one dispatch reached the Device, and the model was shown one result.
        assert_eq!(dispatches(&engine.database, &session), 1, "{mode}");
        let shown = model.bash_output().await;
        let shown =
            shown.unwrap_or_else(|| panic!("{mode}: the model must be shown the tool result"));
        match outcome {
            // A verified refusal names the real code to the model.
            "failed" => assert!(
                shown.contains(code.unwrap()),
                "{mode}: the model sees the real code: {shown:?}"
            ),
            // Without a trusted receipt the model is told the result is unknown and to verify
            // first — and is NOT shown the Device's code, which never reached the Engine.
            "interrupted" => {
                assert!(shown.contains("result is unknown"), "{mode}: {shown:?}");
                assert!(shown.contains("tool_interrupted"), "{mode}: {shown:?}");
                assert!(
                    !shown.contains("PERMISSION_DENIED"),
                    "{mode}: a code from an untrusted reply must not reach the model: {shown:?}"
                );
            }
            _ => {}
        }
        drop(model);
        engine.stop().await;
        device.stop().await;
    }
}
