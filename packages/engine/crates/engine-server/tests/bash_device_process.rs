#![cfg(target_os = "macos")]
//! Model → durable dispatch → the installed Device → SQLite background registration.

#[path = "bash_device_process/process_routes.rs"]
mod process_routes;
#[path = "bash_device_process/live_output.rs"]
mod live_output;
#[path = "bash_device_process/inbox_yield.rs"]
mod inbox_yield;
#[path = "bash_device_process/data_roots.rs"]
mod data_roots;

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;
#[path = "bash_device_process/log_write_failure.rs"]
mod log_write_failure;
#[path = "bash_device_process/secret_redaction.rs"]
mod secret_redaction;
#[path = "bash_device_process/model_output_redaction.rs"]
mod model_output_redaction;

use std::{
    fs,
    path::Path,
    process::Stdio,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full};
use hyper::{Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use reqwest::Client;
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePrivateKey, DecodePublicKey},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::Mutex,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

const PRODUCT: &str = "bash-local-fixture";
const DEADLINE: Duration = Duration::from_secs(35);

/// Standard base64 of 32 zero bytes: a fixture master key enabling `$enc` sealing (CF-29 tests).
fn master() -> zeroize::Zeroizing<String> {
    zeroize::Zeroizing::new(base64::engine::general_purpose::STANDARD.encode([0u8; 32]))
}

fn shell_engine_ops() -> Value {
    json!(["file.stat", "file.read", "exec", "process.status", "process.log", "process.wait", "process.terminate"])
}

type ModelCall = (&'static str, &'static str, Value);

struct Model {
    endpoint: String,
    seen: Arc<Mutex<Vec<Value>>>,
    serving: JoinHandle<()>,
    read_log_for: Option<&'static str>,
}

impl Model {
    async fn start(calls: Vec<(&'static str, Value)>) -> Self {
        Self::start_with_log_read(calls, None).await
    }

    async fn start_with_log_read(
        calls: Vec<(&'static str, Value)>,
        read_log_for: Option<&'static str>,
    ) -> Self {
        let calls = calls.into_iter().map(|(id, args)| (id, "Bash", args)).collect();
        Self::start_with_tools(calls, read_log_for).await
    }

    async fn start_with_tools(calls: Vec<ModelCall>, read_log_for: Option<&'static str>) -> Self {
        Self::start_with_tool_rounds(vec![calls], read_log_for).await
    }

    /// A scripted sequence of raw SSE events per model round: the CF-30 tests split
    /// model text, thinking and tool arguments across deltas to prove the live mask.
    async fn start_with_round_events(rounds: Vec<Vec<String>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let collected = seen.clone();
        let rounds = Arc::new(rounds);
        let serving = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let collected = collected.clone();
                let rounds = rounds.clone();
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let collected = collected.clone();
                    let rounds = rounds.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let body = request.into_body().collect().await?.to_bytes();
                        let mut requests = collected.lock().await;
                        requests.push(serde_json::from_slice(&body).unwrap());
                        let mut stream = String::new();
                        if let Some(events) = rounds.get(requests.len() - 1) {
                            for event in events {
                                stream.push_str(event);
                            }
                        }
                        stream.push_str(&event(
                            "response.completed",
                            json!({"response":{"status":"completed"}}),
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
        Self { endpoint, seen, serving, read_log_for: None }
    }

    async fn start_with_tool_rounds(
        rounds: Vec<Vec<ModelCall>>,
        read_log_for: Option<&'static str>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let collected = seen.clone();
        let rounds = Arc::new(rounds);
        let serving = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let collected = collected.clone();
                let rounds = rounds.clone();
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let collected = collected.clone();
                    let rounds = rounds.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let body = request.into_body().collect().await?.to_bytes();
                        let mut requests = collected.lock().await;
                        requests.push(serde_json::from_slice(&body).unwrap());
                        let mut stream = String::new();
                        if let Some(calls) = rounds.get(requests.len() - 1) {
                            for (index, (id, name, arguments)) in calls.iter().enumerate() {
                                stream.push_str(&event("response.output_item.done", json!({"output_index":index,"item":{
                                    "type":"function_call","call_id":id,"name":name,"arguments":arguments.to_string()
                                }})));
                            }
                        } else if let (2, Some(call)) = (requests.len(), read_log_for) {
                            let output = model_tool_output(&requests[1], call);
                            let path = output
                                .strip_suffix("</tool-result>")
                                .unwrap()
                                .lines()
                                .find_map(|line| line.strip_prefix("Log path "))
                                .expect("the promoted Bash result must give the log path");
                            stream.push_str(&event("response.output_item.done", json!({"output_index":0,"item":{
                                "type":"function_call","call_id":"read-running-log","name":"Read",
                                "arguments":json!({"path":path}).to_string(),
                            }})));
                        } else {
                            stream.push_str(&event(
                                "response.output_text.delta",
                                json!({"delta":"Fixture done"}),
                            ));
                        }
                        stream.push_str(&event(
                            "response.completed",
                            json!({"response":{"status":"completed"}}),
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
            read_log_for,
        }
    }
}

fn model_tool_output<'a>(request: &'a Value, call: &str) -> &'a str {
    request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call_output" && item["call_id"] == call)
        .and_then(|item| item["output"].as_str())
        .expect("scripted model must receive the tool result")
}

impl Drop for Model {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

fn event(kind: &str, mut value: Value) -> String {
    value["type"] = json!(kind);
    format!("event: {kind}\ndata: {value}\n\n")
}

struct Engine {
    child: Child,
    endpoint: String,
    client: Client,
    token: String,
    transport: rsa::RsaPublicKey,
}

impl Engine {
    async fn start(root: &Path, shell: bool) -> Self {
        let operations = if shell {
            json!([
                "file.stat",
                "exec",
                "process.status",
                "process.log",
                "process.wait",
                "process.terminate"
            ])
        } else {
            json!(["file.stat", "file.read", "file.write"])
        };
        Self::start_with(root, operations, None).await
    }

    async fn start_with(root: &Path, operations: Value, token: Option<String>) -> Self {
        Self::start_with_master(root, operations, token, None).await
    }

    /// `master` (standard base64 of 32 bytes) enables the master keyring, so a request
    /// config may carry `$enc` values (CF-17). `None` starts as before.
    async fn start_with_master(
        root: &Path,
        operations: Value,
        token: Option<String>,
        master: Option<zeroize::Zeroizing<String>>,
    ) -> Self {
        let path = root.join("engine.json");
        let mut server = json!({"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"allow",
            "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
            "local_runtime":{"profile_dir":root.join("profile"),
                "device_executable":fixture_device_binary::device_binary(),"scope":{
                "operations":operations,"read_roots":["/"],"write_roots":["/"],"deny_roots":[],"allow_unsandboxed":false}}});
        if let Some(master) = master {
            server["master_keys"] = json!({"active":"fixture","keys":[{"kid":"fixture","key":master.as_str()}]});
        }
        fs::write(&path, json!({
            "server":server,
            "components":{"store":{"type":"sqlite","config":{"path":"fixture.db"}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true}
        }).to_string()).unwrap();
        let executable = Path::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        let mut child = Command::new(executable)
            .env_clear()
            .current_dir(root)
            .args(["--config", path.to_str().unwrap(), "--parent-control"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut line = String::new();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        assert!(
            timeout(DEADLINE, output.read_line(&mut line))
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
        let (token, transport) = match token {
            Some(token) => {
                let public = client.get(format!("{endpoint}/v1/transport-key"))
                    .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                let pem = public["public_key_pem"].as_str()
                    .or_else(|| public["transport_public_key_pem"].as_str())
                    .expect("transport discovery returns a public key");
                (token, rsa::RsaPublicKey::from_public_key_pem(pem).unwrap())
            }
            None => Self::register(&client, &endpoint, PRODUCT).await,
        };
        Self {
            child,
            endpoint,
            client,
            token,
            transport,
        }
    }

    async fn register(client: &Client, endpoint: &str, product: &str) -> (String, rsa::RsaPublicKey) {
        let registration = client
            .post(format!("{endpoint}/v1/products"))
            .json(&json!({"product_id":product,"name":"Bash fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let transport = rsa::RsaPublicKey::from_public_key_pem(
            registration["transport_public_key_pem"].as_str().unwrap(),
        ).unwrap();
        let key = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap())
            .unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            json!({"iss":product,"aud":"anywhere-engine","iat":now,"exp":now+120,
            "product_auth_version":"1","product_key_version":"1"})
            .to_string(),
        );
        let payload = format!("{header}.{claims}");
        let signed = SigningKey::<Sha256>::new(key)
            .sign(payload.as_bytes())
            .to_bytes();
        (format!("{payload}.{}", URL_SAFE_NO_PAD.encode(signed)), transport)
    }

    /// CF-17 `$enc` transport envelope for a value the product declares encrypted.
    fn seal(&self, clear: &str) -> Value {
        use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
        use rsa::Oaep;
        const MAGIC: &[u8] = b"AH2\0";
        let session_key = zeroize::Zeroizing::new(rand::random::<[u8; 32]>());
        let nonce: [u8; 12] = rand::random();
        let wrapped = self.transport
            .encrypt(&mut rand::rngs::OsRng, Oaep::new::<Sha256>(), session_key.as_slice())
            .unwrap();
        let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, session_key.as_slice()).unwrap());
        let mut ciphertext = zeroize::Zeroizing::new(clear.as_bytes().to_vec());
        aes.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(MAGIC), &mut *ciphertext)
            .unwrap();
        let mut wire = MAGIC.to_vec();
        wire.extend(wrapped);
        wire.extend(nonce);
        wire.extend(ciphertext.iter());
        json!({"$enc": URL_SAFE_NO_PAD.encode(wire)})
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

    async fn run(&self, model: &Model, root: &Path, cwd: &Path) -> String {
        self.run_as(model, root, cwd, "bash-fixture", "unattended").await
    }

    async fn run_as(&self, model: &Model, root: &Path, cwd: &Path, request: &str, presence: &str) -> String {
        self.run_with_tools(model, root, cwd, request, presence, Value::Null, None).await
    }

    /// `exec` is the Device's script environment to declare (`Null` declares none): the
    /// same submission otherwise, so the script environment is the only thing that varies.
    async fn run_with(
        &self,
        model: &Model,
        root: &Path,
        cwd: &Path,
        request: &str,
        presence: &str,
        exec: Value,
    ) -> String {
        self.run_with_tools(model, root, cwd, request, presence, exec, None).await
    }

    /// `tools` overrides the built-in whitelist (`None` keeps the Bash/Read default).
    async fn run_with_tools(
        &self,
        model: &Model,
        root: &Path,
        cwd: &Path,
        request: &str,
        presence: &str,
        exec: Value,
        tools: Option<Value>,
    ) -> String {
        let session = self.create_session(request).await;
        self.submit_with_tools(&session, model, root, cwd, request, presence, exec, tools).await;
        session
    }

    async fn create_session(&self, request: &str) -> String {
        let created = self
            .post(
                "/sessions/create",
                json!({"main_agent_id":"m","request_id":format!("{request}-session")}),
            )
            .await;
        created["session_id"].as_str().unwrap().to_owned()
    }

    async fn submit_with_tools(
        &self,
        session: &str,
        model: &Model,
        root: &Path,
        cwd: &Path,
        request: &str,
        presence: &str,
        exec: Value,
        tools: Option<Value>,
    ) {
        let tools = tools.unwrap_or_else(|| if model.read_log_for.is_some() {
            json!(["Bash", "Read"])
        } else {
            json!(["Bash"])
        });
        let request_id = format!("{request}-message");
        let receipt = self.post("/sessions/inputs/submit", json!({"session_id":session,
            "request_id":request_id,"input":{"kind":"message","text":"Run the fixture commands."},"config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":tools},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model.endpoint,"max_retries":0}],
            "devices":{"list":[if exec.is_null() {
                json!({"id":"host-ref","type":"local","root":root})
            } else {
                json!({"id":"host-ref","type":"local","root":root,"exec":exec})
            }]},
            "workspaces":{"active":"current","list":[{"id":"current","path":cwd,"device":"host-ref"}]},
            "permission":{"presence":presence,"attitude":"proceed","description":"Fixture sandbox",
                "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":["{workspace}/private-fixture"]}},
                "rules":[{"tools":"Bash","agents":"*","match":{"command_contains":"ask-marker"},"decision":"ask","reason":"Fixture approval"},
                    {"tools":"Bash","agents":"*","match":{"command_contains":"deny-marker"},"decision":"deny","reason":"Fixture denial"},
                    {"tools":"Bash","agents":"*","match":{"command_contains":".env"},"decision":"deny","reason":"The env file is not the model's to write"}]}
        }})).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":request_id}));
    }

    /// `terms` declares the optional CF-30 model-output term list (`Null` omits it).
    async fn run_with_terms(
        &self,
        model: &Model,
        root: &Path,
        cwd: &Path,
        request: &str,
        exec: Value,
        terms: Value,
    ) -> String {
        let created = self
            .post(
                "/sessions/create",
                json!({"main_agent_id":"m","request_id":format!("{request}-session")}),
            )
            .await;
        let request_id = format!("{request}-message");
        let mut config = json!({
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model.endpoint,"max_retries":0}],
            "devices":{"list":[if exec.is_null() {
                json!({"id":"host-ref","type":"local","root":root})
            } else {
                json!({"id":"host-ref","type":"local","root":root,"exec":exec})
            }]},
            "workspaces":{"active":"current","list":[{"id":"current","path":cwd,"device":"host-ref"}]},
            "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
                "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":["{workspace}/private-fixture"]}}}
        });
        if !terms.is_null() {
            config["model_output_redaction"] = terms;
        }
        let receipt = self.post("/sessions/inputs/submit", json!({"session_id":created["session_id"],
            "request_id":request_id,"input":{"kind":"message","text":"Run the fixture commands."},"config":config})).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":request_id}));
        created["session_id"].as_str().unwrap().to_owned()
    }

    async fn stop(mut self) {
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(DEADLINE, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

fn open_db(root: &Path) -> Connection {
    Connection::open_with_flags(root.join("fixture.db"), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

// @scenario local-background-process-recovery@803c0a19f6e1e86f
#[tokio::test]
async fn device_recovery_settles_unconfirmed_commands_and_registered_background_processes() {
    for registered in [false, true] {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let work = root.join("work");
        fs::create_dir(&work).unwrap();
        let engine = Engine::start_with(&root, json!([
            "file.stat", "exec", "process.status", "process.log", "process.wait", "process.terminate"
        ]), None).await;
        let parent = engine.child.id().unwrap().to_string();
        let original = Command::new("/usr/bin/pgrep").args(["-P", &parent, "-x", "anywhere-device"])
            .output().await.unwrap();
        assert!(original.status.success());
        let device = String::from_utf8(original.stdout).unwrap();
        let model = Model::start_with_log_read(vec![("fixture-exec", json!({
            "intent":"Run the fixture once",
            "command":"printf started >> marker; exec /bin/sleep 8",
            "timeout_ms":if registered { 1000 } else { 30000 },
        }))], None).await;
        let session = engine.run(&model, &root, &work).await;
        let db = open_db(&root);
        let registrations = || db.query_row(
            "SELECT count(*) FROM background_process WHERE session_id = ?1",
            [&session], |row| row.get::<_, u32>(0),
        ).unwrap();
        until(|| work.join("marker").exists().then_some(())).await;
        if registered {
            until(|| (registrations() == 1).then_some(())).await;
        } else {
            assert!(endings(&db).is_empty());
        }
        assert!(Command::new("/bin/kill").args(["-KILL", device.trim()])
            .status().await.unwrap().success());

        if registered {
            let (outcome, reason, wake, body): (String, String, bool, String) = until(|| {
                db.query_row(
                    "SELECT json_extract(origin, '$.outcome'), json_extract(origin, '$.reason'), wake, body
                     FROM inbox WHERE session_id = ?1 AND json_extract(origin, '$.process_id') IS NOT NULL",
                    [&session], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                ).optional().unwrap()
            }).await;
            assert_eq!((outcome.as_str(), reason.as_str(), wake), ("lost", "runtime_ended", false));
            assert!(body.contains("The process exit status is unknown."));
            assert_eq!(registrations(), 0);
            let directory = db.query_row(
                "SELECT registered, outcome FROM view_process_directory WHERE session_id = ?1",
                [&session], |row| Ok((row.get::<_, bool>(0)?, row.get::<_, String>(1)?)),
            ).unwrap();
            assert_eq!(directory, (false, "lost".into()));
            let notices = db.query_row(
                "SELECT count(*) FROM inbox WHERE session_id = ?1 AND json_extract(origin, '$.process_id') IS NOT NULL",
                [&session], |row| row.get::<_, u32>(0),
            ).unwrap();
            assert_eq!(notices, 1);
        } else {
            let ending = until(|| endings(&db).pop()).await;
            assert_eq!(ending["outcome"], "interrupted");
            assert_eq!(ending["error"]["code"], "RESULT_UNKNOWN");
            assert_eq!(ending["error"]["dispatch_stage"], "sent");
            assert_eq!(ending["error"]["result_certainty"], "unknown");
            assert_eq!(registrations(), 0);
        }
        assert_eq!(fs::read_to_string(work.join("marker")).unwrap(), "started");
        let replacement = timeout(DEADLINE, async {
            loop {
                let children = Command::new("/usr/bin/pgrep").args(["-P", &parent, "-x", "anywhere-device"])
                    .output().await.unwrap();
                if children.status.success() && children.stdout != device.as_bytes() {
                    break String::from_utf8(children.stdout).unwrap();
                }
                sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        assert_eq!(replacement.lines().count(), 1);
        engine.stop().await;
    }
}

fn endings(db: &Connection) -> Vec<Value> {
    db.prepare("SELECT content FROM journal WHERE type = 'tool.ended' ORDER BY seq")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect()
}

async fn until<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "fixture did not reach expected state"
        );
        // 10 ms: an in-process SQLite query (the tiering in AGENTS.md). The
        // 50 ms tier is for an HTTP round trip, which this poll never makes.
        sleep(Duration::from_millis(10)).await;
    }
}

fn pid(path: &Path) -> Option<rustix::process::Pid> {
    let text = fs::read_to_string(path).ok()?;
    if !text.ends_with('\n') {
        return None;
    }
    rustix::process::Pid::from_raw(text.trim().parse().ok()?)
}

// @scenario bash-timeout-contract@15e96aabe87a1236
// @scenario command-tool-outcome-boundaries@72cb0121f0d3e9c7
// @scenario process-registry-edges@532e2dcdfa75c28b
// @scenario permission-redline-env@a28fa08ecdc13df0
// @scenario bash-foreground-budget@807e81353edb10e0
// @scenario sandbox-permission-layers@1603dec01b4b8412
// sandbox-permission-layers 经过 1，在真实 Seatbelt 设备上：有边界、设备有沙箱 → 判定可信，命令严格按原策略
// 在沙箱里跑；`{workspace}` 之外写不出去（`../outside-marker`），`read.deny` 点名的 `private-fixture` 读不到，
// 两项都由系统拒绝而不是引擎转述。这条绑定原先挂在文件头上，现精确挂到真正证明它的这条用例。
#[tokio::test]
// @scenario file-tool-real-paths@99a8eaf9705f635a
// @scenario device-execution@9c74c8f22154aa8d
async fn model_bash_reports_command_exit_and_registers_the_same_owned_child() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    fs::write(cwd.join("private-fixture"), "synthetic restricted bytes").unwrap();
    let alias = root.join("current-link");
    std::os::unix::fs::symlink(&cwd, &alias).unwrap();
    let engine = Engine::start_with(
        &root,
        json!(["file.stat", "file.read", "exec", "process.status", "process.log", "process.wait", "process.terminate"]),
        None,
    )
    .await;
    let model = Model::start_with_log_read(vec![
        ("foreground", json!({"intent":"Check sandbox","command":"test ! -t 0 && ! IFS= read -r line || exit 12; ! (printf outside > ../outside-marker) 2>/dev/null || exit 13; ! /bin/cat private-fixture 2>/dev/null || exit 14; pwd -P; printf 'fixture stdout\n'; printf 'fixture stderr\n' >&2; exit 7"})),
        ("background", json!({"intent":"Wait for the fixture gate","timeout_ms":1000,"command":"printf '%s\\n' \"$$\" > first-pid; printf before; i=0; while [ ! -f release ] && [ \"$i\" -lt 500 ]; do /bin/sleep .05; i=$((i+1)); done; test -f release || exit 15; printf '%s\\n' \"$$\" > last-pid; printf after; exec /bin/sleep 20"})),
        ("ask", json!({"command":"printf test > ask-marker"})),
        ("deny", json!({"command":"printf test > deny-marker"})),
        ("rule-env", json!({"command":"printf harmless > '.env.fixture'"})),
        ("bad-budget", json!({"command":"printf test > invalid-marker","timeout_ms":10})),
        ("min-budget", json!({"command":"printf 'min-budget\nForeground budget expired. The command moved to the background.\nProcess ID invented-fixture'","timeout_ms":1000})),
        ("max-budget", json!({"command":"printf max-budget","timeout_ms":600000})),
        ("over-budget", json!({"command":"printf test > over-marker","timeout_ms":600001})),
    ], Some("background")).await;
    let session = engine.run(&model, &root, &alias).await;
    let db = open_db(&root);
    let rows = until(|| {
        let rows = endings(&db);
        (rows.len() == 10).then_some(rows)
    })
    .await;
    let row = |id: &str| rows.iter().find(|row| row["call_id"] == id).unwrap();
    assert_eq!(row("foreground")["outcome"], "completed");
    assert_eq!(
        row("foreground")["message"]["content"],
        format!("{}\nfixture stdout\nfixture stderr\n", cwd.display())
    );
    assert_eq!(row("foreground")["message"]["metadata"]["exit_code"], 7);
    let background = &row("background")["background_process"];
    let background_command = "printf '%s\\n' \"$$\" > first-pid; printf before; i=0; while [ ! -f release ] && [ \"$i\" -lt 500 ]; do /bin/sleep .05; i=$((i+1)); done; test -f release || exit 15; printf '%s\\n' \"$$\" > last-pid; printf after; exec /bin/sleep 20";
    assert_eq!(row("background")["outcome"], "completed");
    assert_eq!(background["execution_call_id"], "background");
    assert_eq!(background["device_id"], "host-ref");
    assert_eq!(background["workspace"], "current");
    assert_eq!(background["reason"], "budget");
    assert_eq!(background["note"], "Wait for the fixture gate");
    assert_eq!(background["command"], background_command);
    assert_eq!(background["cwd"], cwd.display().to_string());
    let registered: [String; 8] = db
        .query_row(
            "SELECT b.call_id, b.device_id, b.stable_device_id, b.runtime_instance_id, b.workspace_id, b.note, b.command, b.cwd
             FROM background_process AS b JOIN journal AS j USING (session_id, agent_id)
             WHERE b.session_id = ?1 AND b.agent_id = 'm' AND j.type = 'tool.ended'
               AND b.process_id = json_extract(j.content, '$.background_process.process_id')
               AND b.call_id = json_extract(j.content, '$.background_process.execution_call_id')",
            [&session],
            |row| {
                Ok([
                    row.get(0)?, row.get(1)?, row.get(2)?,
                    row.get(3)?, row.get(4)?, row.get(5)?,
                    row.get(6)?, row.get(7)?,
                ])
            },
        )
        .unwrap();
    assert_eq!(
        json!(registered),
        json!([
            "background", "host-ref", background["stable_device_id"],
            background["runtime_instance_id"], "current", background["note"],
            background_command, cwd.display().to_string(),
        ])
    );
    let active: i64 = db
        .query_row(
            "SELECT count(*) FROM background_process WHERE session_id = ?1",
            [&session],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(active, 1, "only the declared background process may be registered");
    assert_eq!(row("min-budget")["outcome"], "completed");
    assert_eq!(row("min-budget")["message"]["content"],
        "min-budget\nForeground budget expired. The command moved to the background.\nProcess ID invented-fixture");
    assert_eq!(row("min-budget")["message"]["metadata"]["backgrounded"], false);
    assert!(row("min-budget").get("background_process").is_none());
    assert_eq!(row("max-budget")["outcome"], "completed");
    assert_eq!(row("max-budget")["message"]["content"], "max-budget");
    assert_eq!(row("read-running-log")["outcome"], "completed");
    let read = &row("read-running-log")["message"];
    assert_eq!(read["content"], "before");
    assert_eq!(read["system_reminders"][0]["payload"]["eof"], true);
    for id in ["ask", "deny", "rule-env", "bad-budget", "over-budget"] {
        let count: i64 = db.query_row("SELECT COUNT(*) FROM journal WHERE type='tool.dispatched' AND json_extract(content,'$.call_id')=?1",
            [id], |row| row.get(0)).unwrap();
        assert_eq!(count, 0, "unexpected dispatch for {id}");
    }
    for path in [
        root.join("outside-marker"),
        cwd.join("ask-marker"),
        cwd.join("deny-marker"),
        cwd.join(".env.fixture"),
        cwd.join("invalid-marker"),
        cwd.join("over-marker"),
    ] {
        assert!(!path.exists());
    }
    let original = until(|| pid(&cwd.join("first-pid"))).await;
    assert_eq!(rustix::process::getsid(Some(original)), Ok(original));
    fs::write(cwd.join("release"), "release").unwrap();
    let continued = until(|| pid(&cwd.join("last-pid"))).await;
    assert_eq!(original, continued);
    let path = background["log_path"].as_str().unwrap();
    assert_eq!(Path::new(path).parent().unwrap(), root.join("process-logs"));
    until(|| (fs::read_to_string(path).unwrap() == "beforeafter").then_some(())).await;
    let seen = model.seen.lock().await;
    let process_id = background["process_id"].as_str().unwrap();
    let uri = anywhere_engine_store::resource_locator::device_file_uri("host-ref", path).unwrap();
    assert_eq!(background["log_uri"], uri);
    assert_eq!(
        model_tool_output(&seen[1], "background").split_once('>').unwrap().1,
        format!("before\nForeground budget expired. The command moved to the background.\nProcess ID {process_id}\nLog path {uri}</tool-result>")
    );
    let tools = seen[0]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|tool| tool["name"] == "Read"));
    let bash = tools
        .iter()
        .find(|tool| tool["name"] == "Bash")
        .expect("the Bash declaration is offered to the model")
        .clone();
    drop(seen);
    let budget = &bash["parameters"]["properties"]["timeout_ms"];
    assert_eq!(budget["minimum"], json!(1000));
    assert_eq!(budget["maximum"], json!(600000));
    assert_eq!(budget["default"], json!(30000));
    engine.stop().await;
    assert_eq!(
        rustix::process::test_kill_process(original),
        Err(rustix::io::Errno::SRCH)
    );
}

#[tokio::test]
// @scenario device-entry-exec@7ff12d29bae8b99a
async fn product_exec_returns_the_real_foreground_result_and_enforces_host_scope() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let engine = Engine::start(&root, true).await;
    let mut input = json!({"authorization_context_id":"product-fixture",
        "workspace":{"id":"current","path":root,"device":{"id":"host-ref","type":"local","root":root}},
        "request_id":"fixture-exec", "command":"printf 'foreground'; exit 7", "timeout_ms":30000,
        "apply_sandbox":true,"sandbox_paths":{"writable":[root]}, "outside_sandbox":false});
    let result = engine.post("/v1/devices/exec", input.clone()).await;
    assert_eq!(
        result,
        json!({"exit_code":7,"output":"foreground","timed_out":false,"truncated":false})
    );

    input["request_id"] = json!("fixture-denied");
    input["apply_sandbox"] = json!(false);
    input["command"] = json!("printf forbidden > product-denied");
    let denied = engine
        .client
        .post(format!("{}/v1/devices/exec", engine.endpoint))
        .bearer_auth(&engine.token)
        .json(&input)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);
    let denied: Value = denied.json().await.unwrap();
    assert_eq!(denied["error"], "PERMISSION_DENIED");
    assert_eq!(denied["dispatch_stage"], "not_sent");
    assert_eq!(denied["result_certainty"], "not_executed");
    assert!(!root.join("product-denied").exists());
    engine.stop().await;
}

#[tokio::test]
// @scenario approval-before-dispatch@2464a66b9deab261
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
// @scenario bash-frozen-execution@08271edeff0f99ea
async fn named_bash_approval_dispatches_the_frozen_action_only() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    let alternate = root.join("alternate");
    let selected = root.join("selected");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&alternate).unwrap();
    std::os::unix::fs::symlink(&workspace, &selected).unwrap();
    let engine = Engine::start(&root, true).await;
    let db = open_db(&root);
    for (id, rebind) in [("original", false), ("rebind", true)] {
        let marker = workspace.join(format!("ask-marker-{id}"));
        let call_id = format!("named-approval-{id}");
        let command = format!("printf approved > ask-marker-{id}");
        let model = Model::start(vec![(if rebind { "ask-rebind" } else { "ask-original" }, json!({"command":command,"cwd":selected}))]).await;
        let session = engine.run_as(&model, &root, &workspace, &call_id, "attended").await;
        let fact = |kind: &str| {
            db.query_row("SELECT content FROM journal WHERE session_id=?1 AND type=?2", rusqlite::params![session, kind],
                |row| row.get::<_, String>(0))
                .optional().unwrap().map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
        };
        let started = until(|| fact("approval.started")).await;
        assert_eq!(started["reviewer"], "user");
        assert_eq!(started["reason"]["verdict"], "ask");
        assert_eq!(started["reason"]["rule_index"], 0);
        assert_eq!(started["action"]["arguments"]["command"], command);
        let execution = &started["action"]["bash_execution"];
        assert_eq!(execution["device_id"], "host-ref");
        assert!(execution["stable_device_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert_eq!(execution["cwd"], json!(workspace));
        assert_eq!(execution["sandbox_paths"], json!({
            "writable":[workspace], "write_denied":[], "read_denied":[workspace.join("private-fixture")],
        }));
        assert!(started["action"].get("resolved_paths").is_none());
        assert!(fact("tool.dispatched").is_none());
        assert!(!marker.exists());
        if rebind {
            fs::remove_file(&selected).unwrap();
            std::os::unix::fs::symlink(&alternate, &selected).unwrap();
        }
        let block_id = &started["block_id"];
        let receipt = engine.post("/sessions/blocks/respond", json!({
            "session_id": session, "block_id": block_id,
            "response": {"kind": "approval", "decision": "approved"},
        })).await;
        assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
        let ended = until(|| fact("tool.ended")).await;
        assert_eq!(ended["outcome"], "completed");
        assert_eq!(fs::read_to_string(marker).unwrap(), "approved");
        assert!(!alternate.join(format!("ask-marker-{id}")).exists());
        let dispatched = fact("tool.dispatched").unwrap();

        assert_eq!(dispatched, json!({"call_id":started["call_id"],"block_id":started["block_id"]}));
        until(|| fact("run.ended")).await;
    }
    engine.stop().await;
}

#[tokio::test]
async fn a_file_only_host_scope_lists_bash_without_dispatching_it() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let engine = Engine::start(&root, false).await;
    let model = Model::start(vec![(
        "unavailable-on-device",
        json!({"command":"printf test > unauthorized-marker"}),
    )])
    .await;
    engine.run(&model, &root, &root).await;
    let db = open_db(&root);
    until(|| {
        let total: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM journal WHERE type='run.ended'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        (total == 1).then_some(())
    })
    .await;
    let requests = model.seen.lock().await;
    assert!(requests[0]["tools"].as_array().unwrap().iter().any(|tool| tool["name"] == "Bash"));
    let count: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM journal WHERE type='tool.dispatched'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    assert!(!root.join("unauthorized-marker").exists());
    drop(requests);
    engine.stop().await;
}

// @scenario device-exec-environment@b99c08038e7416db
#[tokio::test]
async fn the_real_local_device_runs_the_script_in_its_declared_script_environment() {
    // CF-28, 经过 1–4 / 应该看到 1 和 3, on the real local Rust Device: the variables
    // reach the environment of the process the command really runs in, inside the
    // Seatbelt sandbox the bounded permission asks for.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start(&root, true).await;
    // One command three sessions run. It reports what the process sees, and what a child
    // process it starts sees. `AW_MISSING` is declared by nobody.
    let probe = r#"v="${AW_EXEC_TEST-unset}|${AW_EMPTY-unset}|${AW_MISSING-unset}|$PATH"; c="$(sh -c 'printf %s "${AW_EXEC_TEST-unset}"')"; printf '%s|%s\n' "$v" "$c""#;
    #[cfg(target_os = "macos")]
    const BASE: &str = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
    #[cfg(target_os = "linux")]
    const BASE: &str = "/usr/local/bin:/usr/bin:/bin:/usr/local/sbin:/usr/sbin:/sbin";
    let literal = "a b'\"$literal with spaces";
    // One session per Model; the DB is shared, so each run waits for its own tool result.
    async fn run(engine: &Engine, model: &Model, root: &Path, cwd: &Path, request: &'static str, exec: Value) -> (String, Value) {
        let session = engine.run_with(model, root, cwd, request, "unattended", exec).await;
        let db = open_db(root);
        let row = until(|| {
            let rows = endings(&db);
            rows.into_iter().find(|row| row["call_id"] == request)
        })
        .await;
        (session, row)
    }

    // 经过 1: a table with a literal and an empty string.
    let first = Model::start(vec![("env-first", json!({"command": probe}))]).await;
    let (session_a, row) = run(&engine, &first, &root, &cwd, "env-first", json!({"env": {"AW_EXEC_TEST": literal, "AW_EMPTY": ""}})).await;
    assert_eq!(row["outcome"], "completed", "{row}");
    // 应该看到 1: the literal byte for byte; the empty string is set and empty (not
    // `unset`); an undeclared variable is absent; the Device's base PATH is still there.
    assert_eq!(
        row["message"]["content"],
        format!("{literal}||unset|{BASE}|{literal}\n"),
        "the command ran in the declared environment: {row}"
    );
    // The Device host's own environment is untouched.
    assert!(std::env::var_os("AW_EXEC_TEST").is_none());

    // 经过 3: another session on the same Device declares a different table.
    let second = Model::start(vec![("env-second", json!({"command": probe}))]).await;
    let (_, row_b) = run(&engine, &second, &root, &cwd, "env-second", json!({"env": {"AW_EXEC_TEST": "other-session"}})).await;
    assert_eq!(row_b["outcome"], "completed", "{row_b}");
    assert_eq!(row_b["message"]["content"], format!("other-session|unset|unset|{BASE}|other-session\n"));

    // 经过 4: a later full config without a script environment.
    let bare = Model::start(vec![("env-bare", json!({"command": probe}))]).await;
    let (_, row_c) = run(&engine, &bare, &root, &cwd, "env-bare", Value::Null).await;
    assert_eq!(row_c["outcome"], "completed", "{row_c}");
    assert_eq!(
        row_c["message"]["content"],
        format!("unset|unset|unset|{BASE}|unset\n"),
        "a config without a script environment starts the command without one: {row_c}"
    );

    // 应该看到 2: the journal carries the literal only where the product declared it —
    // never in a dispatch fact or a tool result, of any of the three sessions. Journal rows
    // are JSON and the literal contains quotes, so each row is decoded and walked; a raw
    // text search would miss it behind JSON escaping.
    fn holds(value: &Value, text: &str) -> bool {
        match value {
            Value::String(found) => found == text,
            Value::Array(items) => items.iter().any(|item| holds(item, text)),
            Value::Object(fields) => fields.values().any(|field| holds(field, text)),
            _ => false,
        }
    }
    let rows: Vec<(String, Value)> = {
        let db = rusqlite::Connection::open_with_flags(root.join("fixture.db"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut statement = db.prepare("SELECT type, content FROM journal").unwrap();
        statement
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .map(|(kind, content)| (kind, serde_json::from_str::<Value>(&content).unwrap()))
            .collect()
    };
    let carrying: Vec<&str> = rows.iter().filter(|(_, value)| holds(value, literal)).map(|(kind, _)| kind.as_str()).collect();
    assert_eq!(carrying, ["input.received"], "the literal is recorded once, where the product declared it, and nowhere else");
    engine.stop().await;
}
