//! Signed product requests and a real scheduler drive the hook and summary HTTP calls.
// @scenario hook-step-intake-order@25db722859eab06f
// @proves CF-17 CF-26 HK-02 HK-12 CP-05 SV-13

mod pre_compact_support;
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{fs, net::Ipv4Addr, path::Path, process::Stdio, time::{Duration, Instant, UNIX_EPOCH}};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePrivateKey, DecodePublicKey},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

use pre_compact_support::{complete_model, receive, reply, seal};

const WAIT: Duration = Duration::from_secs(30);
const PRODUCT: &str = "pre-compact-http-fixture";
const AGENT: &str = "fixture-primary";
const BEARER: &str = "synthetic-pre-compact-http-only";
const NOTE: &str = "Preserve the build result Ω";

struct Engine {
    child: Child,
    origin: String,
    http: Client,
    token: Zeroizing<String>,
    transport: RsaPublicKey,
    database: Connection,
}

impl Engine {
    async fn start(dir: &Path) -> Self {
        Self::start_with_archive(dir, None).await
    }

    async fn start_with_archive(dir: &Path, archive_root: Option<&Path>) -> Self {
        Self::start_with_stderr(dir, archive_root, Stdio::inherit()).await
    }

    async fn start_with_stderr(dir: &Path, archive_root: Option<&Path>, stderr: Stdio) -> Self {
        let config = dir.join("engine.json");
        let database = dir.join("engine.db");
        let mut declaration = json!({
            "server": {
                "deployment_mode":"single", "host":"127.0.0.1", "port":0, "local_devices":"deny",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${PRE_COMPACT_FIXTURE_MASTER}"}]},
            },
            "components": {"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth": {"allow_product_registration":true},
        });
        if let Some(root) = archive_root {
            declaration["server"]["local_devices"] = json!("allow");
            declaration["server"]["local_runtime"] = json!({
                "profile_dir": dir.join("device-profile"),
                "device_executable": fixture_device_binary::device_binary(), "scope": {
                    "operations": ["file.stat", "file.read", "file.write"],
                    "read_roots": [root], "write_roots": [root], "deny_roots": [],
                    "allow_unsandboxed": true,
                },
            });
        }
        fs::write(&config, declaration.to_string()).unwrap();
        let key = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        if cfg!(windows) {
            command.env("TEMP", dir).env("TMP", dir).env("USERPROFILE", dir);
        }
        let mut child = command
            .env("PRE_COMPACT_FIXTURE_MASTER", key.as_str())
            .env("TOKIO_WORKER_THREADS", "2")
            .current_dir(dir)
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let mut line = String::new();
        let ready = BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).await.unwrap();
        assert_ne!(ready, 0, "Engine must announce readiness");
        let origin = line.trim_end().strip_prefix("Engine started: ").unwrap().to_owned();
        let http = Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0).timeout(WAIT).build().unwrap();
        let registration: Value = http.post(format!("{origin}/v1/products"))
            .json(&json!({"product_id": PRODUCT, "name":"Pre-compact test fixture"}))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(registration["product_id"], PRODUCT);
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let transport = RsaPublicKey::from_public_key_pem(registration["transport_public_key_pem"].as_str().unwrap()).unwrap();
        let database = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self { child, origin, http, token: jwt(PRODUCT, private), transport, database }
    }

    async fn post(&self, path: &str, payload: Value, expected: StatusCode) -> Value {
        let response = self.http.post(format!("{}{path}", self.origin))
            .bearer_auth(self.token.as_str()).json(&payload).send().await.unwrap();
        let status = response.status();
        let raw = response.text().await.unwrap();
        assert!(!raw.contains(BEARER));
        let body: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(status, expected, "POST {path}: {:?}", body["error"]);
        body
    }

    async fn subscribe(&self, session: &str) -> (Value, Observation) {
        let opening = self.post("/sessions/timeline/read",
            json!({"session_id":session,"agent_id":AGENT}), StatusCode::OK).await;
        let response = self.http.post(format!("{}/sessions/updates/subscribe", self.origin))
            .bearer_auth(self.token.as_str())
            .json(&json!({
                "session_id":session,"agent_id":AGENT,"observation_cursor":opening["observation_cursor"],
            }))
            .send().await.unwrap().error_for_status().unwrap();
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        let mut observation = Observation { response, pending: Vec::new() };
        let (event, preview) = observation.next().await;
        assert_eq!(event, "live_snapshot");
        assert!(preview["items"].as_array().unwrap().iter().all(|item| item["kind"] != "compaction"));
        (opening, observation)
    }

    async fn wait_ended(&self, session: &str, run: Option<&str>) -> Value {
        loop {
            let raw = self.database.query_row(
                "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
                 AND type = 'run.ended' AND (?3 IS NULL OR run_id = ?3) ORDER BY seq DESC LIMIT 1",
                params![session, AGENT, run],
                |row| row.get::<_, String>(0),
            ).optional().unwrap();
            if let Some(raw) = raw {
                return serde_json::from_str(&raw).unwrap();
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    async fn stop(mut self) {
        self.child.stdin.as_mut().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(self.child.wait().await.unwrap().success());
    }
}

struct Observation {
    response: reqwest::Response,
    pending: Vec<u8>,
}

impl Observation {
    async fn next(&mut self) -> (String, Value) {
        loop {
            if let Some(end) = self.pending.windows(2).position(|bytes| bytes == b"\n\n") {
                let bytes: Vec<_> = self.pending.drain(..end + 2).collect();
                let frame = std::str::from_utf8(&bytes).unwrap();
                if frame.starts_with(':') {
                    continue;
                }
                let event = frame.lines().find_map(|line| line.strip_prefix("event: ")).unwrap();
                let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
                return (event.to_owned(), serde_json::from_str(data).unwrap());
            }
            let chunk = self.response.chunk().await.unwrap().expect("SSE disconnected");
            self.pending.extend_from_slice(&chunk);
        }
    }
}

fn jwt(product: &str, private: RsaPrivateKey) -> Zeroizing<String> {
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":product,"aud":"anywhere-engine","iat":now,"exp":now+300,
        "product_auth_version":"1","product_key_version":"1",
    }).to_string());
    let input = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(private).sign(input.as_bytes());
    Zeroizing::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes())))
}

// @proves CF-07 CF-11 CF-17
#[tokio::test]
async fn submitted_flat_step_boundary_hook_runs_before_the_model() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({
            "request_id":"flat-hook-session","main_agent_id":AGENT,
        }), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let accepted = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"flat-hook-input",
            "input":{"kind":"message","text":"Fixture input"},
            "config":{
                "agent":{"name":"assistant","model_policy":{"model_id":"fixture"},"tools":[]},
                "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                    "base_url":format!("http://{}/v1", model.local_addr().unwrap()),
                    "context_window_tokens":32768,"max_tokens":1024,"input_types":["text/plain"]}],
                "permission":{"preset":"readonly"},
                "hooks":[{"id":"before-model","event":"step_boundary","mode":"sync",
                    "url":format!("http://{}/boundary", hook.local_addr().unwrap()),
                    "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}")),
                        "X-Fixed":"fixture-public", "X-Custom-Credential":seal(&engine.transport, "synthetic-custom-value")},
                    "timeout_s":5.0,"on_failure":"fail"}],
            },
        }), StatusCode::OK).await;
        assert_eq!(accepted, json!({"request_id":"flat-hook-input","status":"accepted"}));

        let (stream, path, headers, callback) = tokio::select! {
            callback = pre_compact_support::receive_headers(&hook) => callback,
            _ = model.accept() => panic!("the model ran before the declared step_boundary Hook"),
        };
        assert_eq!(path, "/boundary");
        assert_eq!(headers["authorization"], format!("Bearer {BEARER}"));
        assert_eq!(headers["x-fixed"], "fixture-public");
        assert_eq!(headers["x-custom-credential"], "synthetic-custom-value");
        assert_eq!(callback["event"], "step_boundary");
        assert_eq!(callback["session_id"], session);
        assert_eq!(callback["agent_id"], AGENT);
        let initial_event = callback["event_id"].as_str().filter(|id| !id.is_empty()).unwrap();
        assert_eq!(callback["payload"]["phase"], "initial");
        assert_eq!(callback["payload"]["pending_inputs"][0]["request_id"], "flat-hook-input");
        assert_eq!(callback["payload"]["pending_inputs"][0]["kind"], "message");
        assert_eq!(callback["payload"]["pending_inputs"][0]["text"], "Fixture input");
        assert_eq!(callback["payload"]["context_compacted"], false);
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            r#"{"action":"inject","title":"Boundary","text":"Include the flat Hook note"}"#).await;

        let (stream, _, _, callback) = receive(&hook).await;
        assert_ne!(callback["event_id"], initial_event);
        assert_eq!(callback["payload"], json!({
            "phase":"before_step", "pending_inputs":[], "context_compacted":false,
        }));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;

        let (stream, _, _, model_request) = receive(&model).await;
        let messages = model_request["input"].to_string();
        assert!(messages.find("Fixture input").unwrap() < messages.find("Include the flat Hook note").unwrap());
        complete_model(stream, "Handled fixture input").await;
        assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        engine.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn invalid_flat_hook_declarations_are_refused_before_intake() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let created = engine.post("/sessions/create", json!({
            "request_id":"invalid-flat-hook-session","main_agent_id":AGENT,
        }), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let hook = json!({
            "id":"before-model", "event":"step_boundary", "mode":"sync",
            "url":"https://example.invalid/boundary",
            "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},
            "timeout_s":5.0, "on_failure":"fail",
        });
        let changed = |name: &str, value: Value| {
            let mut invalid = hook.clone();
            invalid[name] = value;
            invalid
        };
        let mut missing_failure_action = hook.clone();
        missing_failure_action.as_object_mut().unwrap().remove("on_failure");
        let cases = [
            json!([hook, hook]),
            json!([changed("event", json!("unknown"))]),
            json!([changed("mode", json!("async"))]),
            json!([changed("url", json!("file:///tmp/hook"))]),
            json!([changed("timeout_s", json!(0))]),
            json!([changed("on_failure", json!("deny"))]),
            json!([missing_failure_action]),
            json!([changed("matcher", json!(["*"]))]),
            json!([changed("state_reads", json!({"someone-else":["revision"]}))]),
            json!([changed("state_writes", json!(["revision", "revision"]))]),
            json!([changed("auth_secret", seal(&engine.transport, BEARER))]),
            json!({"step_boundary": [{"hooks": [{
                "id": "grouped-hook", "url": "https://example.invalid/boundary",
                "auth_secret": seal(&engine.transport, BEARER), "timeout_s": 5.0,
            }]}]}),
            json!([changed("headers", json!({"aUtHoRiZaTiOn":BEARER}))]),
            json!([changed("headers", json!({"X-Label":"bad\r\nvalue"}))]),
            json!([changed("headers", json!({"X-Label":"one", "x-label":"two"}))]),
        ];
        for (index, hooks) in cases.into_iter().enumerate() {
            let invalid = engine.post("/sessions/inputs/submit", json!({
                "session_id":session, "request_id":format!("invalid-hook-{index}"),
                "input":{"kind":"message", "text":"Fixture input"},
                "config_patch":{"hooks":hooks},
            }), StatusCode::BAD_REQUEST).await;
            assert_eq!(invalid["error"]["code"], "INVALID_CONFIG");
        }
        engine.stop().await;
    }).await.unwrap();
}

// @scenario async-notify@512c05ffd5eb1a8a
#[tokio::test]
async fn session_idle_callback_retries_after_commit_without_blocking_the_next_event() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("stderr.log");
        let output = Stdio::from(fs::File::create(&log).unwrap());
        let engine = Engine::start_with_stderr(dir.path(), None, output).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({
            "request_id":"idle-callback", "main_agent_id":AGENT,
        }), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture"}, "tools":[]},
            "models":[{"id":"fixture", "provider":"openai-responses", "name":"fixture",
                "base_url":format!("http://{}/v1", model.local_addr().unwrap()),
                "context_window_tokens":32768,"max_tokens":1024,"input_types":["text/plain"]}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"completed","event":"session_idle","mode":"async","max_retries":1,
                "timeout_s":20.0,"url":format!("http://{}/idle", hook.local_addr().unwrap()),
                "headers":{"X-Callback-Key":seal(&engine.transport, "synthetic-idle-key")}}],
        });
        let submit = |id| engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":id,
            "input":{"kind":"message","text":id},"config":config,
        }), StatusCode::OK);
        let read_status = || engine.post(
            "/sessions/status/read", json!({"session_ids":[session]}), StatusCode::OK,
        );
        let assert_callback = |path: &str, headers: &std::collections::BTreeMap<String, String>, body: &Value| {
            assert_eq!(path, "/idle");
            assert_eq!(headers["x-callback-key"], "synthetic-idle-key");
            assert_eq!(body["event"], "session_idle");
            assert_eq!(body["session_id"], session);
            assert_eq!(body["payload"], json!({"activity":"idle"}));
            assert!(body["event_id"].as_str().is_some_and(|id| !id.is_empty()));
            assert!(body["delivery_id"].as_str().is_some_and(|id| !id.is_empty()));
            assert_eq!(body.as_object().unwrap().len(), 5);
        };

        assert_eq!(submit("first").await["status"], "accepted");
        let (first_model, _, _, _) = receive(&model).await;
        assert_eq!(read_status().await["items"][0]["activity"], "running");
        complete_model(first_model, "first").await;
        let (first_stream, path, headers, first) = pre_compact_support::receive_headers(&hook).await;
        assert_callback(&path, &headers, &first);
        assert_eq!(read_status().await["items"][0]["activity"], "idle");

        assert_eq!(submit("second").await["status"], "accepted");
        let (second_model, _, _, _) = receive(&model).await;
        complete_model(second_model, "second").await;
        let (second_stream, path, headers, second) = pre_compact_support::receive_headers(&hook).await;
        assert_callback(&path, &headers, &second);
        assert_ne!(first["event_id"], second["event_id"]);
        assert_ne!(first["delivery_id"], second["delivery_id"]);
        assert_eq!(read_status().await["items"][0]["activity"], "idle");
        reply(second_stream, "204 No Content", "", "").await;
        reply(first_stream, "429 Too Many Requests", "", "").await;

        let (retry, path, headers, retried) = pre_compact_support::receive_headers(&hook).await;
        assert_callback(&path, &headers, &retried);
        assert_eq!(retried, first);
        reply(retry, "503 Service Unavailable", "", "synthetic-private-idle-reply").await;
        let delivery_id = first["delivery_id"].as_str().unwrap();
        let expected_failure = format!("session_idle delivery={delivery_id} failed");
        let diagnostic = loop {
            let diagnostic = fs::read_to_string(&log).unwrap();
            if diagnostic.lines().any(|line| line == expected_failure) {
                break diagnostic;
            }
            tokio::select! {
                incoming = hook.accept() => panic!("unexpected callback after retry exhaustion: {}", incoming.is_ok()),
                () = sleep(Duration::from_millis(10)) => {}
            }
        };
        assert!(!diagnostic.contains("synthetic-idle-key"));
        assert!(!diagnostic.contains("synthetic-private-idle-reply"));
        assert_eq!(read_status().await["items"][0]["activity"], "idle");
        engine.stop().await;
    }).await.expect("session idle callback fixture completed within budget");
}

#[tokio::test]
async fn submitted_flat_pre_compact_and_stop_hooks_run_at_their_safe_points() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({
            "request_id":"flat-safe-points", "main_agent_id":AGENT,
        }), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let read_status = || engine.post(
            "/sessions/status/read", json!({"session_ids": [session]}), StatusCode::OK,
        );
        let declaration = |event| json!({
            "id":event, "event":event, "mode":"sync", "on_failure":"fail",
            "timeout_s":5.0, "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},
            "url":format!("http://{}/{event}", hook.local_addr().unwrap()),
        });
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture"}, "tools":[],
                "context":{"reserve_ratio":0.01}},
            "models":[{"id":"fixture", "provider":"openai-responses", "name":"fixture",
                "base_url":format!("http://{}/v1", model.local_addr().unwrap()),
                "context_window_tokens":10240, "max_tokens":1024}],
            "permission":{"preset":"readonly"},
            "hooks":[declaration("pre_compact"), declaration("stop")],
        });
        let submit = |id, input| engine.post("/sessions/inputs/submit", json!({
            "session_id":session, "request_id":id, "input":input, "config":config,
        }), StatusCode::OK);
        assert_eq!(submit("seed", json!({"kind":"message", "text":"Fixture prefix ".repeat(250)})).await["status"], "accepted");
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "The first response").await;
        let (stream, path, auth, stop) = tokio::select! {
            callback = receive(&hook) => callback,
            _ = engine.wait_ended(session, None) => panic!("the run ended before the declared stop Hook"),
        };
        assert_eq!(path, "/stop");
        assert_eq!(auth, Some(format!("Bearer {BEARER}")));
        assert_eq!(stop["event"], "stop");
        assert_eq!(stop["session_id"], session);
        assert_eq!(stop["agent_id"], AGENT);
        assert_eq!(stop["payload"], json!({"last_assistant_text":"The first response"}));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"veto","text":"Check the fixture again"}"#).await;
        let (stream, _, _, resumed) = receive(&model).await;
        assert!(resumed.to_string().contains("Check the fixture again"));
        complete_model(stream, "The second response").await;
        let (stream, _, _, next_stop) = receive(&hook).await;
        assert_ne!(stop["event_id"], next_stop["event_id"]);
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        assert_eq!(read_status().await["items"][0]["activity"], "idle");
        let mut compact_config = config.clone();
        compact_config["hooks"].as_array_mut().unwrap().push(declaration("step_boundary"));
        assert_eq!(engine.post("/sessions/inputs/submit", json!({
            "session_id":session, "request_id":"compact", "input":{"kind":"compact"},
            "config":compact_config,
        }), StatusCode::OK).await["status"], "accepted");
        let (stream, path, _, compact) = tokio::select! {
            callback = receive(&hook) => callback,
            _ = model.accept() => panic!("the summary ran before the declared pre_compact Hook"),
        };
        assert_eq!(path, "/pre_compact");
        assert_eq!(compact["event"], "pre_compact");
        assert_eq!(compact["session_id"], session);
        assert_eq!(compact["agent_id"], AGENT);
        assert_eq!(compact["payload"], json!({"trigger":"manual", "request_id":"compact"}));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", &json!({"action":"inject", "text":NOTE}).to_string()).await;
        let (stream, _, _, summary) = receive(&model).await;
        assert!(summary.to_string().contains(NOTE));
        assert_eq!(read_status().await["items"][0]["activity"], "running");
        complete_model(stream, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nFixture summary\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;
        let compact_run = async {
            loop {
                let run = engine.database.query_row(
                    "SELECT run_id FROM journal WHERE session_id = ?1 AND agent_id = ?2
                     AND type = 'context.compaction' AND json_extract(content, '$.request_id') = 'compact'",
                    params![session, AGENT], |row| row.get::<_, String>(0),
                ).optional().unwrap();
                if let Some(run) = run { break run; }
                sleep(Duration::from_millis(10)).await;
            }
        };
        let ended = tokio::select! {
            biased;
            callback = receive(&hook) => panic!("a pure compaction unexpectedly called {}", callback.1),
            _ = model.accept() => panic!("a pure compaction unexpectedly started a regular model step"),
            ended = async {
                let run = compact_run.await;
                engine.wait_ended(session, Some(&run)).await
            } => ended,
        };
        assert_eq!(ended["stop_reason"]["kind"], "compaction_done");
        assert_eq!(read_status().await["items"][0]["activity"], "idle");
        engine.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn sealed_catalogue_fields_are_rejected_without_exposing_their_contents() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let created = engine.post(
            "/sessions/create",
            json!({"request_id":"sealed-catalogue", "main_agent_id":AGENT}),
            StatusCode::OK,
        ).await;
        let session = created["session_id"].as_str().unwrap();
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let endpoint = format!("http://{}/v1", model.local_addr().unwrap());
        let value = seal(&engine.transport, BEARER);
        let base = json!({"name":"research", "description":"Read the fixture"});
        let mut cases = vec![(value.clone(), "subagents"), (json!([value]), "subagents[0]")];
        for (field, path) in [
            ("name", "subagents[0].name"),
            ("label", "subagents[0].label"),
            ("description", "subagents[0].description"),
        ] {
            let mut definition = base.clone();
            definition[field] = seal(&engine.transport, BEARER);
            cases.push((json!([definition]), path));
        }
        let config = |definitions, child_model| json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":["DispatchSubagent"]},
            "models":[{"id":"fixture-model", "provider":"openai-responses", "name":"fixture-model", "base_url":endpoint},
                child_model],
            "permission":{"preset":"readonly"},
            "subagents":definitions,
        });
        let child_model = json!({
            "id":"fixed-child", "provider":"openai-responses", "name":"fixed-child", "base_url":endpoint,
            "api_key":seal(&engine.transport, BEARER),
        });
        for (definitions, field) in cases {
            let invalid = engine.post(
                "/sessions/inputs/submit",
                json!({
                    "session_id":session, "request_id":"sealed-definition",
                    "input":{"kind":"message", "text":"Fixture question"},
                    "config":config(definitions, &child_model),
                }),
                StatusCode::BAD_REQUEST,
            ).await;
            assert_eq!(invalid["error"]["code"], "INVALID_CONFIG");
            assert!(invalid["error"]["message"].as_str().unwrap().starts_with(field));
        }
        let count: i64 = engine.database.query_row(
            "SELECT (SELECT count(*) FROM inbox WHERE session_id=?1) +
                    (SELECT count(*) FROM journal WHERE session_id=?1 AND type='input.received')",
            [session],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(count, 0, "rejected configuration left no admitted input");

        let mut definition = base;
        definition["model_policy"] = json!({"model_id":"fixed-child"});
        let admitted = engine.post(
            "/sessions/inputs/submit",
            json!({
                "session_id":session, "request_id":"sealed-definition",
                "input":{"kind":"message", "text":"Fixture question"},
                "config":config(json!([definition]), &child_model),
            }),
            StatusCode::OK,
        ).await;
        assert_eq!(admitted["status"], "accepted");
        let (stream, _, authorization, request) = receive(&model).await;
        assert!(authorization.is_none());
        let body = request.to_string();
        assert!(body.contains("Read the fixture"));
        assert!(!body.contains(BEARER) && !body.contains("$secret"));
        complete_model(stream, "Fixture answer").await;
        assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        engine.stop().await;
    }).await.unwrap();
}

// @scenario manual-compaction-small-context@ad49e30ce259366e
// @proves CP-11 SV-08
#[tokio::test]
async fn small_manual_compaction_is_reported_in_live_and_reopened_timeline() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post(
            "/sessions/create",
            json!({"request_id": "create", "main_agent_id": AGENT}),
            StatusCode::OK,
        ).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant","model_policy":{"model_id":"fixture"},"tools":[]},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":format!("http://{}/v1", model.local_addr().unwrap()),
                "context_window_tokens":32768,"max_tokens":1024,"input_types":["text/plain"]}],
            "permission":{"preset":"readonly"},
        });
        let (_, mut observation) = engine.subscribe(session).await;
        let submitted = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"short",
            "input":{"kind":"compact","instruction":"maintenance only"},"config":config,
        }), StatusCode::OK).await;
        assert_eq!(submitted, json!({"request_id":"short","status":"accepted"}));

        let (request_card, card) = tokio::select! {
            biased;
            _ = model.accept() => panic!("unexpected summary call"),
            cards = async {
                let mut request_card = None;
                loop {
                    let (event, data) = observation.next().await;
                    if event != "update" {
                        continue;
                    }
                    let mut result = None;
                    for item in data["upsert_items"].as_array().into_iter().flatten() {
                        if item["kind"] == "input" && item["request_id"] == "short" {
                            assert!(request_card.replace(item.clone()).is_none());
                        } else if item["kind"] == "context.compaction" {
                            result = Some(item);
                        }
                    }
                    if let Some(card) = result {
                        break (request_card.expect("the consumed request has its own card"), card.clone());
                    }
                }
            } => cards,
        };
        assert_eq!(request_card["compaction_intent"], true);
        assert_eq!(request_card["input"], json!({"kind":"message", "text":"maintenance only"}));
        assert!(request_card["received_at"].as_f64().is_some_and(|time| time > 0.0));
        assert_eq!(card["outcome"], "skipped");
        assert_eq!(card["trigger"], "manual");
        assert_eq!(card["request_id"], "short");
        assert_eq!(card["reason"], "Context fits within the reserve budget. Compaction was skipped.");
        drop(observation);
        let run = card["run_id"].as_str().unwrap();
        assert_eq!(engine.wait_ended(session, Some(run)).await["stop_reason"]["kind"], "compaction_done");

        let history = engine.post("/sessions/timeline/read", json!({
            "session_id": session,
        }), StatusCode::OK).await;
        assert_eq!(history["items"].as_array().unwrap().iter().find(|item| item["item_id"] == request_card["item_id"]), Some(&request_card));

        let detail = engine.post("/sessions/timeline/read", json!({
            "session_id": session, "run_id": run,
        }), StatusCode::OK).await;
        let items = detail["items"].as_array().unwrap();
        assert_eq!(items.iter().find(|item| item["item_id"] == request_card["item_id"]), Some(&request_card));
        let reopened = items.iter()
            .find(|item| item["kind"] == "context.compaction" && item["run_id"] == run).unwrap();
        assert_eq!(reopened["item_id"], card["item_id"]);
        for field in ["outcome", "trigger", "request_id", "reason"] {
            assert_eq!(reopened[field], card[field], "{field}");
        }
        engine.stop().await;
    }).await.unwrap();
}

// @scenario hook-compaction-and-stop@bfb48b75d4691ca3
#[tokio::test]
async fn signed_compaction_request_reaches_the_product_hook_and_persists_its_notes() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id": AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"},
                "tools":[], "context":{"reserve_ratio":0.001}},
            "models":[{"id":"fixture-model", "provider":"openai-responses", "name":"fixture-model",
                "max_retries":0, "context_window_tokens":102400, "max_tokens":1024,
                "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"digest", "event":"pre_compact", "mode":"sync", "timeout_s":5.0,
                "url":format!("http://{}/compact", hook.local_addr().unwrap()),
                "headers":{
                    "Authorization":seal(&engine.transport, &format!("Bearer {BEARER}")),
                    "X-Fixture":seal(&engine.transport, "synthetic-pre-compact"),
                    "Cookie":seal(&engine.transport, "session=fixture-cookie-value"),
                    "Proxy-Authorization":seal(&engine.transport, "Bearer fixture-proxy-value"),
                }, "on_failure":"fail"}],
        });
        let sent = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"seed",
            "input":{"kind":"message", "text":"Fixture question ".repeat(80)}, "config":config,
        }), StatusCode::OK).await;
        assert_eq!(sent["status"], "accepted");
        let (stream, path, _, _) = receive(&model).await;
        assert_eq!(path, "/v1/responses");
        complete_model(stream, "Fixture answer").await;
        assert_eq!(engine.wait_ended(session, None).await["stop_reason"]["kind"], "model_completed");

        let mut invalid = config.clone();
        invalid["hooks"][0]["url"] = json!("file:///fixture-not-http");
        let invalid = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"invalid-endpoint",
            "input":{"kind":"compact"},"config":invalid,
        }), StatusCode::BAD_REQUEST).await;
        assert_eq!(invalid["error"]["code"], "INVALID_CONFIG");
        assert!(!invalid.to_string().contains("fixture-not-http"));

        let (_, mut observation) = engine.subscribe(session).await;
        let sent = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"compact", "input":{"kind":"compact"},
            "config":config,
        }), StatusCode::OK).await;
        assert_eq!(sent["status"], "accepted");
        let (stream, path, authorization, request) = tokio::select! {
            request = receive(&hook) => request,
            _ = model.accept() => panic!("the summary was dispatched before the product hook"),
        };
        assert_eq!(path, "/compact");
        assert_eq!(authorization.as_deref(), Some(&*format!("Bearer {BEARER}")));
        let event_id = request["event_id"].as_str().filter(|id| !id.trim().is_empty()).unwrap();
        assert_eq!(request, json!({
            "event":"pre_compact", "event_id":event_id, "session_id":session,"agent_id":AGENT,
            "payload":{"trigger":"manual", "request_id":"compact"},
        }));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", &json!({
            "action":"inject", "title":format!("Fixture diagnostic title {BEARER} fixture-cookie-value fixture-proxy-value"), "text":NOTE,
        }).to_string()).await;
        let (stream, path, authorization, summary) = receive(&model).await;
        assert_eq!(path, "/v1/responses");
        assert!(authorization.is_none());
        let prompt = summary.to_string();
        assert!(prompt.contains("Fixture question"));
        assert!(prompt.contains(NOTE));
        assert!(!prompt.contains("Fixture diagnostic title"));

        // Hold the model response until the observer sees both the user request and live progress.
        let mut observed_request_card = None;
        let mut observed_start = None;
        while observed_request_card.is_none() || observed_start.is_none() {
            let (event, data) = observation.next().await;
            if event == "update" {
                for item in data["upsert_items"].as_array().into_iter().flatten() {
                    if item["kind"] == "input" && item["request_id"] == "compact" {
                        assert!(observed_request_card.replace(item.clone()).is_none());
                    }
                }
            } else if event == "live" && data["op"]["put"]["item"]["kind"] == "compaction" {
                assert!(observed_start.replace(data["op"]["put"]["item"].clone()).is_none());
            }
        }
        let request_card = observed_request_card.unwrap();
        assert_eq!(request_card["compaction_intent"], true);
        assert!(request_card.get("into_model_input").is_none());
        let started = observed_start.unwrap();
        let run = request_card["run_id"].as_str().unwrap();
        let operation_id = format!("{run}:0:1");
        let live_key = format!("live:{run}:compaction:{operation_id}");
        assert_eq!(started["item_id"], live_key);
        assert_eq!(started["run_id"], run);
        assert_eq!(started["step"], 0);
        assert!(started["label"].as_str().is_some_and(|label| !label.trim().is_empty()));
        assert!(started["started_at"].as_f64().is_some_and(|time| time > 0.0));
        complete_model(stream, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nFixture summary\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;

        let mut observed_outcome = None;
        loop {
            let (event, data) = observation.next().await;
            if event == "update" {
                for item in data["upsert_items"].as_array().into_iter().flatten() {
                    assert_ne!(item["item_id"], request_card["item_id"], "completion must not repeat the request card");
                    if item["kind"] == "context.compaction" && item["run_id"] == run
                        && item["outcome"] == "failed"
                    {
                        observed_outcome = Some(item.clone());
                    }
                }
            } else if event == "live" {
                assert_ne!(data["op"]["put"]["item"]["item_id"], live_key, "duplicate compaction preview");
            } else if event == "live_remove" && data["item_ids"].as_array().is_some_and(|keys| {
                keys.iter().any(|key| key == &live_key)
            }) {
                assert!(observed_outcome.is_some(), "the committed compaction must precede retirement");
                break;
            }
        }
        drop(observation);

        let end = engine.wait_ended(session, Some(run)).await;
        assert_eq!(end["stop_reason"]["kind"], "compaction_done");
        let history = engine.post("/sessions/timeline/read", json!({
            "session_id":session,"run_id":run,
        }), StatusCode::OK).await;
        assert_eq!(history["run"]["run_id"], run);
        let cards = history["items"].as_array().unwrap();
        let inputs: Vec<_> = cards.iter().filter(|item| item["kind"] == "input").collect();
        let [input] = inputs.as_slice() else { panic!("one original input card expected") };
        assert_eq!(input["item_id"], request_card["item_id"]);
        assert_eq!(input["request_id"], request_card["request_id"]);
        assert_eq!(input["compaction_intent"], request_card["compaction_intent"]);
        assert_eq!(input["input"]["text"], request_card["input"]["text"]);
        assert!(input.get("into_model_input").is_none());
        let outcomes: Vec<_> = cards.iter().filter(|item| item["kind"] == "context.compaction").collect();
        let [outcome] = outcomes.as_slice() else { panic!("one public compaction conclusion expected") };
        assert_eq!(outcome["run_id"], run);
        assert_eq!(outcome["request_id"], input["request_id"]);
        assert_eq!(outcome["outcome"], "failed");
        let mut statement = engine.database.prepare(
            "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
             AND run_id = ?3 AND type = 'context.compaction'",
        ).unwrap();
        let rows: Vec<_> = statement.query_map(params![session, AGENT, run], |row| row.get::<_, String>(0))
            .unwrap().collect::<Result<_, _>>().unwrap();
        let [raw] = rows.as_slice() else { panic!("one committed compaction conclusion expected") };
        let compacted: Value = serde_json::from_str(raw).unwrap();
        assert_eq!(compacted["operation_id"], operation_id);
        // The model completed. The isolated Engine has no archive Device, so the
        // durable failure must still carry the notes from that actual request.
        assert_eq!(compacted["outcome"], "failed");
        assert_eq!(compacted["reason"], "The compaction archive Device is unavailable");
        assert_eq!(compacted["model"], "fixture-model");
        assert_eq!(compacted["usage"]["prompt_tokens"], 41);
        assert_eq!(compacted["hook_notes"], json!([{"id":"digest","text":NOTE}]));
        assert!(!raw.contains("Fixture diagnostic title"));
        let diagnostics = engine.post("/sessions/hooks/diagnostics/read", json!({"session_id":session,"agent_id":AGENT}), StatusCode::OK).await;
        assert_eq!(diagnostics["hook_diagnostics"], json!([{
            "timing":"pre_compact", "id":"digest", "call_count":1,
            "failure_count":0, "last_failure_reason":null,
            "last_reply_title":"Fixture diagnostic title [redacted] [redacted] [redacted]",
        }]));
        let leaked: bool = engine.database.query_row(
            "SELECT EXISTS(SELECT 1 FROM journal WHERE session_id = ?1 AND instr(content, ?2) > 0)",
            params![session, BEARER], |row| row.get(0),
        ).unwrap();
        assert!(!leaked);
        drop(statement);
        engine.stop().await;
    }).await.expect("pre_compact HTTP fixture completed within budget");
}

// @scenario agent-snapshot-fields@bc3be84b2e5464dd
// @scenario config-change-hints@cee0b3398160252b
// @scenario environment-notice@d9a6a1f8e98c05af
// @proves CP-12 V-19 SV-09
#[tokio::test]
// @scenario compaction-format-fallback@7aec89468ebb0c1a
async fn compaction_only_notifies_and_reopens_with_a_projected_estimate() {
    timeout(WAIT, async {
        let directory = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(directory.path());
        let archive_root = root.join("workspace");
        fs::create_dir_all(archive_root.join(".anywhere/compaction")).unwrap();
        let log = root.join("compaction.log");
        let engine = Engine::start_with_stderr(&root, Some(&archive_root), Stdio::from(fs::File::create(&log).unwrap())).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"meter", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let target = json!({"session_id":session,"agent_id":AGENT});
        let config = json!({
            "agent":{
                "name":"assistant","model_policy":{"model_id":"fixture-model"},"tools":["Read"],
                "system_prompt":"Fixture system prefix","context":{"trigger_ratio":0.8,"reserve_ratio":0.00005},
            },
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model","max_retries":0,
                "base_url":format!("http://{}/v1", model.local_addr().unwrap()),
                "context_window_tokens":1000000,"max_tokens":1024,"input_types":["text/plain"]}],
            "permission":{"preset":"workspace_default"},
            "devices":{"list":[{"id":"archive-device","type":"local","root":archive_root}]},
            "workspaces":{"active":"workspace","list":[{"id":"workspace","path":archive_root,"device":"archive-device"}]},
        });
        let submit = |request_id, input| engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":request_id,"input":input,"config":config,
        }), StatusCode::OK);
        let opening = || engine.post("/sessions/timeline/read", json!({"session_id":session}), StatusCode::OK);
        let large = "Foldable fixture prefix ".repeat(250);
        assert_eq!(submit("seed", json!({"kind":"message","text":large})).await["status"], "accepted");
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "Preserved fixture tail").await;
        engine.wait_ended(session, None).await;
        let measured = opening().await["snapshot"]["agents"][0]["context_usage"].clone();
        assert_eq!(measured["basis"], "usage");
        assert_eq!(measured["used"], 49);
        let read = opening().await;
        let before = read["snapshot"]["agents"][0].clone();
        let items = read["items"].as_array().unwrap();
        let run = items.iter().find(|item| item["kind"] == "run").unwrap();
        assert_eq!(run["usage"], before["session_usage"], "{run}");
        assert!(items.iter().any(|item| item["kind"] != "run" && item["usage"]["prompt_tokens"] == 41), "{items:?}");
        assert_eq!(before["session_usage"]["prompt_tokens"], 41);
        assert_eq!(before["session_usage"]["completion_tokens"], 8);
        assert_eq!(before["last_call"]["completion_tokens"], 8);
        let input: i64 = engine.database.query_row(
            "SELECT json_extract(content,'$.usage.prompt_tokens') FROM journal
             WHERE session_id=?1 AND agent_id=?2 AND type='run.ended' ORDER BY seq DESC LIMIT 1",
            params![session, AGENT], |row| row.get(0)).unwrap();
        assert_eq!(input, 41);

        assert_eq!(submit("fail", json!({"kind":"compact","instruction":"Failed maintenance"})).await["status"], "accepted");
        let (stream, _, _, _) = receive(&model).await;
        reply(stream, "400 Bad Request", "Content-Type: application/json\r\n", r#"{"error":{"message":"fixture summary failure"}}"#).await;
        loop {
            let finished = engine.database.query_row(
                "SELECT EXISTS(SELECT 1 FROM journal WHERE session_id=?1 AND agent_id=?2
                 AND type='context.compaction' AND json_extract(content,'$.outcome')='failed')
                 AND EXISTS(SELECT 1 FROM view_agent WHERE session_id=?1 AND agent_id=?2 AND status='idle')",
                params![session, AGENT], |row| row.get::<_, bool>(0),
            ).unwrap();
            if finished { break; }
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(opening().await["snapshot"]["agents"][0]["context_usage"], measured);

        let (_, mut observation) = engine.subscribe(session).await;
        let mut retry_config = config.clone();
        retry_config["models"][0]["max_retries"] = json!(1);
        assert_eq!(engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"compact","input":{"kind":"compact","instruction":"Only compact"},
            "config":retry_config,
        }), StatusCode::OK).await["status"], "accepted");
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "private-invalid-summary").await;
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nFixture compacted summary\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;
        let (run, estimate) = loop {
            let (event, docs) = observation.next().await;
            if event != "update" { continue; }
            let Some(compaction) = docs["upsert_items"].as_array().and_then(|items| items.iter().find(|item| {
                item["kind"] == "context.compaction" && item["outcome"] == "completed"
            })) else { continue; };
            let usage = &docs["snapshot"]["agents"][0]["context_usage"];
            assert_eq!(usage["basis"], "estimate", "first completion docs frame");
            assert!(usage["used"].as_u64().is_some_and(|used| used > 49));
            assert_eq!(usage["complete"], true);
            break (compaction["run_id"].as_str().unwrap().to_owned(), usage.clone());
        };
        let ended = engine.wait_ended(session, Some(&run)).await;
        assert_eq!(ended["stop_reason"]["kind"], "compaction_done");
        let archive: String = engine.database.query_row(
            "SELECT json_extract(content, '$.archive') FROM journal WHERE session_id=?1 AND run_id=?2 AND type='context.compaction'",
            params![session, run], |row| row.get(0),
        ).unwrap();
        let archive: Value = serde_json::from_str(&archive).unwrap();
        assert_eq!(archive["name"], "Fixture compaction");
        assert!(archive.get("description").is_none());
        let model_calls: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND agent_id=?2 AND run_id=?3 AND type='model.call'",
            params![session, AGENT, run], |row| row.get(0),
        ).unwrap();
        assert_eq!(model_calls, 0);
        assert!(engine.database.query_row(
            "SELECT context_used IS NULL FROM view_agent WHERE session_id=?1 AND agent_id=?2",
            params![session, AGENT], |row| row.get::<_, bool>(0),
        ).unwrap());
        let (reopened_screen, mut reopened) = engine.subscribe(session).await;
        assert_eq!(reopened_screen["snapshot"]["agents"][0]["context_usage"], estimate);
        assert_eq!(reopened_screen["snapshot"]["agents"][0]["session_usage"], before["session_usage"]);
        assert!(reopened_screen["snapshot"]["agents"][0]["run_usage"].is_null());
        assert_eq!(opening().await["snapshot"]["agents"][0]["context_usage"], estimate);
        let detail = engine.post("/v1/sessions/context", target, StatusCode::OK).await;
        let wire = &detail["wire"];
        assert_eq!(wire["token_distribution"]["total_estimated"], estimate["used"]);
        let request = wire["request"].to_string();
        for section in ["Fixture system prefix", "Read", "Preserved fixture tail", "Fixture compacted summary"] {
            assert!(request.contains(section), "missing {section}");
        }
        assert!(!request.contains("Foldable fixture prefix"));

        let next_workspace = root.join("next-workspace");
        fs::create_dir(&next_workspace).unwrap();
        fs::write(archive_root.join("workspace-check.txt"), "Original workspace marker").unwrap();
        assert_eq!(submit("next", json!({"kind":"message","text":"Resume the fixture"})).await["status"], "accepted");
        let (stream, _, _, before_update) = receive(&model).await;
        assert!(!before_update["input"].to_string().contains("workspace_switch"));
        let moved = engine.post("/sessions/inputs/submit", json!({
            "session_id":session, "request_id":"move-workspace", "input":{"kind":"config_update"},
            "config_patch":{"workspaces":{"active":"next-workspace","list":[
                {"id":"workspace","path":archive_root,"device":"archive-device"},
                {"id":"next-workspace","path":next_workspace,"device":"archive-device"},
            ]}},
        }), StatusCode::OK).await;
        assert_eq!(moved["status"], "accepted");
        assert_eq!(opening().await["snapshot"]["agents"][0]["workspace"]["id"], "workspace");
        let read = json!({"type":"response.output_item.done","output_index":0,"item":{
            "type":"function_call", "call_id":"read-before-move", "name":"Read",
            "arguments":r#"{"path":"workspace-check.txt"}"#,
        }});
        let done = json!({"type":"response.completed","response":{"status":"completed"}});
        reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", &format!("data: {read}\n\ndata: {done}\n\n")).await;
        let (stream, _, _, after_update) = receive(&model).await;
        let input = after_update["input"].to_string();
        let result = input.find("Original workspace marker").expect("tool ran in original workspace");
        let notice = input.find("workspace_switch").expect("next model request includes the change notice");
        assert!(result < notice, "the reminder follows the tool result");
        assert!(input[notice..].contains("next-workspace"));
        let applied = opening().await;
        let agent = &applied["snapshot"]["agents"][0];
        assert_eq!(agent["config_request_id"], "move-workspace");
        assert_eq!(agent["workspace"]["id"], "next-workspace");
        assert_eq!(agent["workspace"]["cwd"], json!(next_workspace));
        complete_model(stream, "Follow-up answer").await;
        loop {
            let (event, docs) = reopened.next().await;
            let usage = &docs["snapshot"]["agents"][0]["context_usage"];
            let agent = &docs["snapshot"]["agents"][0];
            if event == "update" && agent["config_request_id"] == "move-workspace" && usage["basis"] == "usage" {
                assert_eq!(usage["used"], 49);
                assert_eq!(agent["workspace"]["id"], "next-workspace");
                assert_eq!(agent["workspace"]["cwd"], json!(next_workspace));
                break;
            }
        }
        engine.stop().await;
        let diagnostics = fs::read_to_string(log).unwrap();
        let events: Vec<_> = diagnostics.lines().filter_map(|line| line.strip_prefix("compaction_diag "))
            .map(|line| serde_json::from_str::<Value>(line).unwrap()).collect();
        assert!(events.iter().any(|e| e["status"] == 400 && e["stage"] == "response"));
        assert!(events.iter().any(|e| e["stage"] == "invalid_summary" && e["rule"] == "missing_front_matter"));
        assert!(events.iter().any(|e| e["stage"] == "validate" && e["input_tokens"] == 41));
        let retry = events.iter().find(|e| e["stage"] == "retry").expect("summary retry diagnostic");
        assert_eq!(retry["reason"], "invalid_compaction_summary");
        assert_eq!(retry["attempt"], 1);
        assert_eq!(retry["delay_ms"], 1000);
        assert!(events.iter().any(|e| e["stage"] == "output" && e["attempt"] == 2 && e["text_bytes"].as_u64().unwrap() > 0));
        assert!(events.iter().all(|e| e["elapsed_ms"].is_u64() && e["session"] == retry["session"]));
        let stages: Vec<_> = events.iter().filter(|e| e["operation"] == retry["operation"])
            .map(|e| e["stage"].as_str().unwrap()).collect();
        assert_eq!(stages.iter().filter(|s| **s == "send").count(), 2);
        assert!(stages.ends_with(&["archive", "archive_done", "commit", "committed"]));
        for secret in [session, AGENT, &run, "private-invalid-summary", "Fixture compacted summary", "Foldable fixture prefix", "fixture summary failure"] {
            assert!(!serde_json::to_string(&events).unwrap().contains(secret));
        }
    }).await.expect("usage fixture completed within budget");
}

// @proves CP-13 SV-09 SV-14
#[tokio::test]
async fn active_manual_compaction_meters_the_product_mcp_catalogue() {
    timeout(WAIT, async {
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

        let directory = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(directory.path());
        let archive_root = root.join("workspace");
        fs::create_dir_all(archive_root.join(".anywhere/compaction")).unwrap();
        let engine = Engine::start_with_archive(&root, Some(&archive_root)).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mcp_url = format!("http://{}/mcp", mcp.local_addr().unwrap());
        let observed = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&observed);
        let mut fixture = tokio::task::JoinSet::new();
        fixture.spawn(async move {
            loop {
                let (stream, path, auth, request) = receive(&mcp).await;
                assert_eq!(path, "/mcp");
                assert_eq!(auth.as_deref(), Some("Bearer synthetic-pre-compact-http-only"));
                count.fetch_add(1, Ordering::SeqCst);
                let result = match request["method"].as_str().unwrap() {
                    "initialize" => json!({"protocolVersion":request["params"]["protocolVersion"],
                        "capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}),
                    "notifications/initialized" => {
                        reply(stream, "202 Accepted", "Content-Type: application/json\r\n", "").await;
                        continue;
                    }
                    "tools/list" => json!({"tools":[{"name":"ping", "description":"Fixture ping",
                        "inputSchema":{"type":"object","properties":{"text":{"type":"string"}}}}]}),
                    method => panic!("unexpected MCP method {method}"),
                };
                let body = json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string();
                reply(stream, "200 OK", "Content-Type: application/json\r\n", &body).await;
            }
        });

        let created = engine.post("/sessions/create", json!({"request_id":"meter-mcp", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let target = json!({"session_id":session,"agent_id":AGENT});
        let config = json!({
            "agent":{
                "name":"assistant","model_policy":{"model_id":"fixture-model"},"tools":["Read"],
                "context":{"trigger_ratio":0.8,"reserve_ratio":0.00005},
            },
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model","max_retries":0,
                "base_url":format!("http://{}/v1", model.local_addr().unwrap()),
                "context_window_tokens":1000000,"max_tokens":1024,"input_types":["text/plain"]}],
            "permission":{"preset":"workspace_default"},
            "devices":{"list":[{"id":"archive-device","type":"local","root":archive_root}]},
            "workspaces":{"active":"workspace","list":[{"id":"workspace","path":archive_root,"device":"archive-device"}]},
            "mcps":[{"name":"product","transport":"http","url":mcp_url,
                     "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))}}],
        });
        let (_, mut observer) = engine.subscribe(session).await;
        let submitted = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"meter-start",
            "input":{"kind":"message","text":"foldable fixture message ".repeat(250)},"config":config,
        }), StatusCode::OK).await;
        assert_eq!(submitted, json!({"request_id":"meter-start","status":"accepted"}));
        let (normal, _, _, request) = receive(&model).await;
        let tools = &request["tools"];
        if tools.as_array().unwrap().len() != 2 {
            let opening = engine.post("/sessions/timeline/read", json!({"session_id":session}), StatusCode::OK).await;
            panic!("expected two tools, public discovery summary: {}", opening["snapshot"]["agents"][0]["tool_sources"]);
        }
        assert_eq!(tools[0]["name"], "Read");
        assert_eq!(tools[1]["name"], "product__ping");
        let discovery = observed.load(Ordering::SeqCst);
        assert!(discovery > 0);
        let submitted = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"meter-compact",
            "input":{"kind":"compact","instruction":"Only compact"},
        }), StatusCode::OK).await;
        assert_eq!(submitted, json!({"request_id":"meter-compact","status":"accepted"}));
        let queued = loop {
            let (event, update) = observer.next().await;
            if event == "update"
                && let Some(input) = update["snapshot"]["queued_inputs"].as_array().into_iter().flatten()
                    .find(|item| item["request_id"] == "meter-compact")
            {
                break input.clone();
            }
        };
        assert_eq!(queued["kind"], "compact");
        assert_eq!(queued["compaction_intent"], true);
        assert_eq!(queued["content"], "Only compact");
        complete_model(normal, "Preserved fixture tail").await;
        let (summary, _, _, _) = receive(&model).await;
        complete_model(summary, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nCompacted fixture summary\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;
        let (run, estimate) = loop {
            let (event, docs) = observer.next().await;
            if event != "update" { continue; }
            let Some(compaction) = docs["upsert_items"].as_array().and_then(|items| items.iter().find(|item| {
                item["kind"] == "context.compaction" && item["outcome"] == "completed"
            })) else { continue; };
            assert_eq!(docs["snapshot"]["agents"][0]["tool_sources"][0]["status"], "ok");
            let usage = &docs["snapshot"]["agents"][0]["context_usage"];
            assert_eq!(usage["basis"], "estimate");
            assert!(usage["used"].as_u64().is_some_and(|used| used > 49));
            assert!(!docs.to_string().contains("connection_identity"));
            break (compaction["run_id"].as_str().unwrap().to_owned(), usage.clone());
        };
        engine.wait_ended(session, Some(&run)).await;
        let (reopened, _subscription) = engine.subscribe(session).await;
        let committed_agent = &reopened["snapshot"]["agents"][0];
        assert_eq!(committed_agent["context_usage"], estimate);
        let detail = engine.post("/v1/sessions/context", target, StatusCode::OK).await;
        assert_eq!(detail["rev"], committed_agent["rev"]);
        assert_eq!(&detail["wire"]["request"]["tools"], tools);
        let distribution = &detail["wire"]["token_distribution"];
        assert_eq!(distribution["total_estimated"], estimate["used"]);
        assert!(distribution["parts"].as_array().unwrap().iter().any(|part| {
            part["kind"] == "mcp_tools" && part["tokens_estimated"].as_u64().is_some_and(|tokens| tokens > 0)
        }));
        let shown = detail.to_string();
        for private in [BEARER, mcp_url.as_str(), "connection_identity", "annotations"] {
            assert!(!shown.contains(private));
        }
        assert_eq!(observed.load(Ordering::SeqCst), discovery);
        engine.stop().await;
    }).await.expect("product MCP compaction and observation completed within budget");
}

// @scenario hook-step-injection@aca9fc6d48f6c6f1
#[tokio::test]
async fn step_boundary_freezes_each_intake_and_publishes_injections_in_order() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model","max_retries":0,
                       "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"notice","event":"step_boundary","mode":"sync","timeout_s":5.0,
                "url":format!("http://{}/boundary", hook.local_addr().unwrap()),
                "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},"on_failure":"fail"}],
        });
        let send = |request_id, content| engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":request_id,
            "input":{"kind":"message","text":content},"config":config,
        }), StatusCode::OK);
        assert_eq!(send("seed", "first fixture message").await["status"], "accepted");
        let (stream, path, auth, start) = tokio::select! {
            request = receive(&hook) => request,
            _ = model.accept() => panic!("model was dispatched without consulting exec_start"),
        };
        assert_eq!(path, "/boundary");
        assert_eq!(auth.as_deref(), Some(&*format!("Bearer {BEARER}")));
        assert_eq!(start["session_id"], session);
        assert_eq!(start["agent_id"], AGENT);
        assert_eq!(start["payload"]["phase"], "initial");
        assert_eq!(start["payload"]["pending_inputs"].as_array().unwrap().len(), 1);
        assert_eq!(start["payload"]["pending_inputs"][0]["request_id"], "seed");
        assert_eq!(send("late", "second fixture message").await["status"], "accepted");
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"inject","title":"Notice","text":"first fixture notice"}).to_string()).await;

        let (stream, _, _, step) = receive(&hook).await;
        assert_eq!(step["session_id"], session);
        assert_eq!(step["agent_id"], AGENT);
        assert_ne!(start["event_id"], step["event_id"]);
        assert_eq!(step["payload"]["phase"], "before_step");
        assert_eq!(step["payload"]["context_compacted"], false);
        assert_eq!(step["payload"]["pending_inputs"].as_array().unwrap().len(), 1);
        assert_eq!(step["payload"]["pending_inputs"][0]["request_id"], "late");
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"inject","title":"Notice","text":"second fixture notice"}).to_string()).await;
        let (stream, _, _, request) = receive(&model).await;
        let wire = request.to_string();
        let first = wire.find("first fixture message").unwrap();
        let start_notice = wire.find("first fixture notice").unwrap();
        let second = wire.find("second fixture message").unwrap();
        let step_notice = wire.find("second fixture notice").unwrap();
        assert!(first < start_notice && start_notice < second && second < step_notice);
        complete_model(stream, "Fixture answer").await;
        assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        let run: String = engine.database.query_row(
            "SELECT run_id FROM journal WHERE session_id=?1 AND agent_id=?2 AND type='run.started'",
            params![session, AGENT], |row| row.get(0),
        ).unwrap();

        let mut query = engine.database.prepare(
            "SELECT source_key, content FROM journal WHERE session_id=?1 AND run_id=?2
             AND type='input.received' AND source_key LIKE 'hook:%' ORDER BY seq",
        ).unwrap();
        let rows = query.query_map(params![session, run], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, String>(1)?,
        ))).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, format!("hook:notice:{run}:exec_start"));
        assert_eq!(rows[1].0, format!("hook:notice:{run}:step:0"));
        for (_, content) in rows {
            let content: Value = serde_json::from_str(&content).unwrap();
            assert_eq!(content["kind"], "system_notice");
            assert_eq!(content["source"], "inbox");
            assert_eq!(content["wake"], false);
        }
        drop(query);
        let timeline = engine.post("/sessions/timeline/read", json!({
            "session_id":session, "expand_recent":1,
        }), StatusCode::OK).await;
        let items = timeline["items"].as_array().unwrap();
        assert!(items.iter().any(|item| item["request_id"] == "seed"));
        assert!(items.iter().all(|item| {
            let content = item.to_string();
            !content.contains("first fixture notice") && !content.contains("second fixture notice")
        }));
        engine.stop().await;
    }).await.expect("step boundary HTTP fixture completed within budget");
}

#[tokio::test]
async fn withdrawn_input_discards_the_hook_reply_and_rechecks_the_boundary() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let config = json!({
            "agent":{"name":"assistant","model_policy":{"model_id":"fixture"},"tools":[]},
            "models":[{"id":"fixture","name":"fixture","provider":"openai-responses",
                "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"notice","event":"step_boundary","mode":"sync",
                "url":format!("http://{}/boundary", hook.local_addr().unwrap()),
                "timeout_s":5.0,"on_failure":"fail"}],
        });
        for (case, status, answer) in [
            ("inject", "200 OK", r#"{"action":"inject","title":"Notice","text":"stale fixture reply"}"#),
            ("fail", "500 Internal Server Error", "{}"),
        ] {
            let created = engine.post("/sessions/create", json!({
                "request_id":case,"main_agent_id":AGENT,
            }), StatusCode::OK).await;
            let session = created["session_id"].as_str().unwrap();
            let send = |id, text| engine.post("/sessions/inputs/submit", json!({
                "session_id":session,"request_id":id,"input":{"kind":"message","text":text},"config":config,
            }), StatusCode::OK);
            assert_eq!(send("seed", "fixture start").await["status"], "accepted");
            let (stream, _, _, initial) = receive(&hook).await;
            assert_eq!(initial["payload"]["phase"], "initial");
            assert_eq!(send("late", "withdrawn fixture input").await["status"], "accepted");
            reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;

            let (stream, _, _, frozen) = receive(&hook).await;
            assert_eq!(frozen["payload"]["phase"], "before_step");
            assert_eq!(frozen["payload"]["pending_inputs"][0]["request_id"], "late");
            let withdrawn = engine.post("/sessions/inputs/withdraw", json!({
                "session_id":session,"input_request_id":"late",
            }), StatusCode::OK).await;
            assert_eq!(withdrawn["status"], "withdrawn");
            reply(stream, status, "Content-Type: application/json\r\n", answer).await;

            let (stream, _, _, refreshed) = tokio::select! {
                request = receive(&hook) => request,
                _ = model.accept() => panic!("model was called before the new boundary was consulted"),
            };
            assert_eq!(refreshed["payload"]["phase"], "before_step");
            assert_eq!(refreshed["payload"]["pending_inputs"], json!([]));
            assert_ne!(frozen["event_id"], refreshed["event_id"]);
            reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
            let (stream, _, _, request) = receive(&model).await;
            let request = request.to_string();
            assert!(request.contains("fixture start"));
            assert!(!request.contains("withdrawn fixture input"));
            assert!(!request.contains("stale fixture reply"));
            complete_model(stream, "Fixture reply").await;
            assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        }
        let created = engine.post("/sessions/create", json!({
            "request_id":"current-failure","main_agent_id":AGENT,
        }), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        assert_eq!(engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"seed",
            "input":{"kind":"message","text":"fixture start"},"config":config,
        }), StatusCode::OK).await["status"], "accepted");
        let (stream, _, _, initial) = receive(&hook).await;
        assert_eq!(initial["payload"]["phase"], "initial");
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        let (stream, _, _, boundary) = receive(&hook).await;
        assert_eq!(boundary["payload"]["phase"], "before_step");
        reply(stream, "500 Internal Server Error", "Content-Type: application/json\r\n", "{}").await;
        let terminal = tokio::select! {
            terminal = engine.wait_ended(session, None) => terminal,
            _ = model.accept() => panic!("a current failure must stop before the model call"),
        };
        assert_eq!(terminal["outcome"], "failed");
        assert!(terminal["stop_reason"]["text"].as_str().unwrap().contains("invalid response"));
        let leases: i64 = engine.database.query_row(
            "SELECT count(*) FROM lease WHERE session_id = ?1",
            [session], |row| row.get(0),
        ).unwrap();
        assert_eq!(leases, 0);
        engine.stop().await;
    }).await.expect("the withdrawn input fixture settled");
}

// @scenario hook-step-injection@aca9fc6d48f6c6f1
#[tokio::test]
// @scenario hook-node-reachability@56de02800201f124
// @scenario hook-start-abort-boundaries@6bd4d1fe2fc94ad0
async fn failed_start_hook_publishes_terminal_without_opening_a_model_step() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let (_, mut observation) = engine.subscribe(session).await;
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model","max_retries":0,
                       "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"gate","event":"step_boundary","mode":"sync","timeout_s":5.0,
                "url":format!("http://{}/boundary", hook.local_addr().unwrap()),
                "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},"on_failure":"fail"}],
        });
        let sent = engine.post("/sessions/inputs/submit", json!({
            "session_id":session, "request_id":"seed",
            "input":{"kind":"message","text":"run the fixture"}, "config":config,
        }), StatusCode::OK).await;
        assert_eq!(sent["status"], "accepted");
        let (stream, _, _, consultation) = tokio::select! {
            request = receive(&hook) => request,
            _ = model.accept() => panic!("model dispatched before startup consultation"),
        };
        assert_eq!(consultation["session_id"], session);
        assert_eq!(consultation["agent_id"], AGENT);
        assert_eq!(consultation["payload"]["phase"], "initial");
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            r#"{"action":"invalid"}"#).await;

        let final_agent = tokio::select! {
            _ = model.accept() => panic!("failed startup dispatched a model request"),
            _ = hook.accept() => panic!("failed startup consulted the next boundary"),
            agent = async {
                loop {
                    let (event, data) = observation.next().await;
                    if event != "update" { continue; }
                    let Some(agent) = data.pointer("/snapshot/agents/0") else { continue };
                    assert!(
                        agent["status"] != "running",
                        "failed startup published as running",
                    );
                    if agent["last_outcome"] == "failed" {
                        break agent.clone();
                    }
                }
            } => agent,
        };
        assert_eq!(final_agent["status"], "idle");
        assert_eq!(final_agent["last_outcome"], "failed");
        let end = engine.wait_ended(session, None).await;
        assert_eq!(end["stop_reason"]["kind"], "failed");
        assert!(end["stop_reason"]["text"].as_str().unwrap().contains("invalid response"));
        let diagnostics = engine.post("/sessions/hooks/diagnostics/read", json!({"session_id":session,"agent_id":AGENT}), StatusCode::OK).await;
        assert_eq!(diagnostics["hook_diagnostics"], json!([{
            "timing":"step_boundary", "id":"gate", "call_count":1,
            "failure_count":1, "last_failure_reason":"invalid response",
        }]));
        drop(observation);
        engine.stop().await;
    }).await.expect("failed start HTTP fixture completed within budget");
}

// @proves HK-06
#[tokio::test]
async fn signed_hook_diagnostics_count_attempts_and_retain_only_safe_failure_reasons() {
    timeout(WAIT, async {
        const OTHER_PRODUCT: &str = "other-hook-test-product";
        const PRIVATE_REPLY: &str = "synthetic-private-hook-reply";
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let target = json!({"session_id":session,"agent_id":AGENT});
        let read = || engine.post("/sessions/hooks/diagnostics/read", target.clone(), StatusCode::OK);
        assert_eq!(read().await["hook_diagnostics"], json!([]));

        let url = format!("http://{}/private-callback", hook.local_addr().unwrap());
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                "max_retries":0,"base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"notice","event":"step_boundary","mode":"sync","timeout_s":10.0,
                "url":url,"headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},"on_failure":"pass"}],
        });
        let receipt = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"seed","input":{"kind":"message","text":"fixture"},"config":config,
        }), StatusCode::OK).await;
        assert_eq!(receipt["status"], "accepted");

        let (stream, _, _, start) = receive(&hook).await;
        assert_eq!(start["payload"]["phase"], "initial");
        assert_eq!(read().await["hook_diagnostics"], json!([{
            "timing":"step_boundary", "id":"notice", "call_count":1,
            "failure_count":0, "last_failure_reason":null,
        }]));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", PRIVATE_REPLY).await;

        let (stream, _, _, step) = receive(&hook).await;
        assert_eq!(step["payload"]["phase"], "before_step");
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "Fixture answer").await;
        assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        let listed = read().await;
        assert_eq!(listed["hook_diagnostics"], json!([{
            "timing":"step_boundary", "id":"notice", "call_count":2,
            "failure_count":1, "last_failure_reason":"invalid response",
        }]));
        assert!(!listed.to_string().contains(&url));
        for private in [PRIVATE_REPLY, BEARER] {
            assert!(!listed.to_string().contains(private));
            let leaked: bool = engine.database.query_row(
                "SELECT EXISTS(SELECT 1 FROM journal WHERE session_id=?1 AND instr(content, ?2)>0)",
                params![session, private], |row| row.get(0),
            ).unwrap();
            assert!(!leaked);
        }

        let registration: Value = engine.http.post(format!("{}/v1/products", engine.origin))
            .json(&json!({"product_id":OTHER_PRODUCT,"name":"Unrelated product"}))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let response = engine.http.post(format!("{}/sessions/hooks/diagnostics/read", engine.origin))
            .bearer_auth(jwt(OTHER_PRODUCT, private).as_str()).json(&target)
            .send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let denied: Value = response.json().await.unwrap();
        assert_eq!(denied["error"], "AGENT_NOT_FOUND");
        assert!(denied.get("hook_diagnostics").is_none());
        engine.stop().await;
    }).await.expect("hook diagnostics HTTP fixture completed within budget");
}

// @scenario hook-user-prompt@0a414d3c5477f06b
// @proves HK-01 HK-02 HK-06 HK-10
#[tokio::test]
async fn step_boundary_hook_recognizes_the_user_message_and_can_only_append() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let model_endpoint = format!("http://{}/v1", model.local_addr().unwrap());
        let hook_endpoint = hook.local_addr().unwrap();
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                "max_retries":0,"base_url":model_endpoint}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"context", "event":"step_boundary", "mode":"sync", "on_failure":"pass",
                "timeout_s":5.0, "url":format!("http://{hook_endpoint}/boundary"),
                "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))}}],
        });
        let submit = |session: &str| engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"req-7",
            "input":{"kind":"message","text":"把这个接口改成流式"},"config":config,
        }), StatusCode::OK);
        // Drive each session to completion before starting the next, so every
        // hook consultation on the single listener belongs to the session at hand.
        let mut sessions = Vec::new();
        for name in ["append", "invalid"] {
            let created = engine.post("/sessions/create", json!({"request_id":name, "main_agent_id":AGENT}), StatusCode::OK).await;
            sessions.push((name, created["session_id"].as_str().unwrap().to_owned()));
        }
        let (session, run) = {
            let (name, session) = &sessions[0];
            assert_eq!(*name, "append");
            let sent = submit(session).await;
            assert_eq!(sent["status"], "accepted");
            let (stream, _, auth, start) = receive(&hook).await;
            assert_eq!(auth.as_deref(), Some(&*format!("Bearer {BEARER}")));
            let event_id = start["event_id"].as_str()
                .filter(|id| !id.trim().is_empty()).unwrap();
            assert_eq!(start, json!({
                "event": "step_boundary", "event_id": event_id,
                "session_id": session, "agent_id": AGENT,
                "payload": {
                    "phase": "initial", "context_compacted": false,
                    "pending_inputs": [{
                        "kind": "message", "request_id": "req-7",
                        "title": "把这个接口改成流式", "text": "把这个接口改成流式",
                    }],
                },
            }));
            reply(stream, "200 OK", "Content-Type: application/json\r\n",
                &json!({"action":"inject","title":"项目状态","text":"current branch main, CI green"}).to_string()).await;

            // The next read point has an empty list: pass, nothing injected (HK-10).
            // It runs before the first model call sees anything.
            let (stream, _, _, step) = receive(&hook).await;
            assert_eq!(step["session_id"], *session);
            assert_ne!(step["event_id"], start["event_id"]);
            assert_eq!(step["payload"]["phase"], "before_step");
            assert_eq!(step["payload"]["pending_inputs"], json!([]));
            reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
            let (stream, _, _, request) = receive(&model).await;
            let wire = request.to_string();
            let user = wire.find("把这个接口改成流式").unwrap();
            let notice = wire.find("current branch main, CI green").unwrap();
            assert!(user < notice, "the injection must follow the user message");
            complete_model(stream, "Fixture answer").await;
            assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
            let run: String = engine.database.query_row(
                "SELECT run_id FROM journal WHERE session_id=?1 AND agent_id=?2 AND type='run.started'",
                params![session, AGENT], |row| row.get(0),
            ).unwrap();
            (session.clone(), run)
        };
        let mut query = engine.database.prepare(
            "SELECT source_key, content FROM journal WHERE session_id=?1 AND run_id=?2
             AND type='input.received' ORDER BY seq",
        ).unwrap();
        let received = query.query_map(params![session, run], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, String>(1)?,
        ))).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        drop(query);
        // The user message, the engine's environment notice and the injection share
        // the journal; the committed order puts the user message before the injection.
        let user_index = received.iter().position(|(_, content)| {
            serde_json::from_str::<Value>(content).unwrap()["request_id"] == "req-7"
        }).unwrap();
        let notice_index = received.iter().position(|(key, _)| *key == format!("hook:context:{run}:exec_start")).unwrap();
        assert!(user_index < notice_index, "the injection follows the user message");
        let user_row: Value = serde_json::from_str(&received[user_index].1).unwrap();
        assert_eq!(user_row["kind"], "user_message");
        assert_eq!(user_row["messages"][0]["content"], "把这个接口改成流式");
        let notice_row: Value = serde_json::from_str(&received[notice_index].1).unwrap();
        assert_eq!(notice_row["kind"], "system_notice");
        assert_eq!(notice_row["source"], "inbox");
        assert_eq!(notice_row["wake"], false);
        assert_eq!(notice_row["hook_run_id"], run);
        assert_eq!(notice_row["title"], "项目状态");
        let notices: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND source_key LIKE 'hook:%'",
            params![session], |row| row.get(0),
        ).unwrap();
        assert_eq!(notices, 1, "an empty pending list must not inject");

        // An invalid decision is a failure: on_failure=pass lets the user message
        // through untouched, only the diagnostic keeps the reason (HK-06).
        let (name, session) = &sessions[1];
        assert_eq!(*name, "invalid");
        assert_eq!(submit(session).await["status"], "accepted");
        let (stream, _, _, start) = receive(&hook).await;
        assert_eq!(start["payload"]["phase"], "initial");
        assert_eq!(start["payload"]["pending_inputs"][0]["kind"], "message");
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"deny","reason":"hook refuses"}"#).await;
        // The step:0 read point has an empty list; the same pass policy applies.
        let (stream, _, _, step) = receive(&hook).await;
        assert_eq!(step["payload"]["phase"], "before_step");
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        let (stream, _, _, request) = receive(&model).await;
        assert!(request.to_string().contains("把这个接口改成流式"));
        assert!(!request.to_string().contains("hook refuses"));
        complete_model(stream, "Fixture answer").await;
        assert_eq!(engine.wait_ended(session, None).await["outcome"], "completed");
        let hook_rows: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND source_key LIKE 'hook:%'",
            params![session], |row| row.get(0),
        ).unwrap();
        assert_eq!(hook_rows, 0, "an invalid decision must not inject");
        let diagnostics = engine.post("/sessions/hooks/diagnostics/read", json!({"session_id":session,"agent_id":AGENT}), StatusCode::OK).await;
        assert_eq!(diagnostics["hook_diagnostics"], json!([{
            "timing":"step_boundary", "id":"context", "call_count":2,
            "failure_count":1, "last_failure_reason":"invalid response",
        }]));

        engine.stop().await;
    }).await.expect("user prompt hook fixture completed within budget");
}

// @scenario hook-config-and-injection-boundaries@a069cd7f3dc92ba2
// @proves HK-01 HK-02 HK-06 HK-10
#[tokio::test]
async fn duplicate_handler_ids_reject_at_load_and_injection_text_respects_the_declared_bound() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let handler = |id: &str, event: &str, on_failure: &str| json!({
            "id":id, "event":event, "mode":"sync", "timeout_s":5.0,
            "url":format!("http://{}/boundary", hook.local_addr().unwrap()),
            "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))}, "on_failure":on_failure,
        });
        let rejected = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"duplicate-id","input":{"kind":"message","text":"fixture"},
            "config_patch":{"hooks":[handler("digest", "step_boundary", "pass"), handler("digest", "pre_compact", "pass")]},
        }), StatusCode::BAD_REQUEST).await;
        assert_eq!(rejected["error"]["code"], "INVALID_CONFIG");
        let untouched: i64 = engine.database.query_row(
            "SELECT (SELECT count(*) FROM inbox WHERE session_id=?1)
                    + (SELECT count(*) FROM journal WHERE session_id=?1 AND type='input.received')",
            params![session], |row| row.get(0),
        ).unwrap();
        assert_eq!(untouched, 0, "a rejected configuration left no admitted input");

        let config = |on_failure: &str| json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                "max_retries":0,"base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[handler("notice", "step_boundary", on_failure)],
        });
        // on_failure=pass: an over-limit injection is ignored and the run continues; the
        // exact 8000 character injection goes through in full (HK-02, HK-10).
        let pass_session = engine.post("/sessions/create", json!({"request_id":"bounded-pass", "main_agent_id":AGENT}), StatusCode::OK).await["session_id"].as_str().unwrap().to_owned();
        engine.post("/sessions/inputs/submit", json!({
            "session_id":pass_session,"request_id":"seed","input":{"kind":"message","text":"fixture"},"config":config("pass"),
        }), StatusCode::OK).await;
        let (stream, _, _, start) = receive(&hook).await;
        assert_eq!(start["payload"]["phase"], "initial");
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"inject","title":"Notice","text":"x".repeat(8001)}).to_string()).await;
        let (stream, _, _, step) = receive(&hook).await;
        assert_eq!(step["payload"]["phase"], "before_step");
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"inject","title":"Notice","text":"x".repeat(8000)}).to_string()).await;
        let (stream, _, _, request) = receive(&model).await;
        let wire = request.to_string();
        assert!(wire.contains(&"x".repeat(8000)), "the exact bound must inject in full");
        complete_model(stream, "Fixture answer").await;
        assert_eq!(engine.wait_ended(&pass_session, None).await["outcome"], "completed");
        let over_limit: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND agent_id=?2
             AND type='input.received' AND source_key LIKE 'hook:%'",
            params![pass_session, AGENT], |row| row.get(0),
        ).unwrap();
        assert_eq!(over_limit, 1, "only the in-bound injection is committed");
        let diagnostics = engine.post("/sessions/hooks/diagnostics/read", json!({"session_id":pass_session,"agent_id":AGENT}), StatusCode::OK).await;
        assert_eq!(diagnostics["hook_diagnostics"], json!([{
            "timing":"step_boundary", "id":"notice", "call_count":2,
            "failure_count":1, "last_failure_reason":"invalid response",
        }]));

        // on_failure=fail: the same over-limit reply closes the run as failed and never
        // dispatches the model (HK-06).
        let fail_session = engine.post("/sessions/create", json!({"request_id":"bounded-fail", "main_agent_id":AGENT}), StatusCode::OK).await["session_id"].as_str().unwrap().to_owned();
        engine.post("/sessions/inputs/submit", json!({
            "session_id":fail_session,"request_id":"seed","input":{"kind":"message","text":"fixture"},"config":config("fail"),
        }), StatusCode::OK).await;
        let (stream, _, _, start) = receive(&hook).await;
        assert_eq!(start["payload"]["phase"], "initial");
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"inject","title":"Notice","text":"x".repeat(8001)}).to_string()).await;
        let ended = tokio::select! {
            _ = model.accept() => panic!("a failed injection must not dispatch the model"),
            _ = hook.accept() => panic!("a failed start must not consult the next boundary"),
            ended = engine.wait_ended(&fail_session, None) => ended,
        };
        assert_eq!(ended["outcome"], "failed");
        assert!(ended["stop_reason"]["text"].as_str().unwrap().contains("invalid response"));
        let over_limit: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND instr(content, ?2)>0",
            params![fail_session, "x".repeat(8001)], |row| row.get(0),
        ).unwrap();
        assert_eq!(over_limit, 0, "the over-limit text must not reach durable facts");
        engine.stop().await;
    }).await.expect("injection bound fixture completed within budget");
}

// @scenario hook-compaction-and-stop@bfb48b75d4691ca3
// @scenario hook-terminal-ownership@80c8a15f9b6460cf
// @proves HK-02 HK-14
#[tokio::test]
async fn stop_hook_payload_carries_the_end_identity_and_a_veto_continues_the_run() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model", "provider":"openai-responses", "name":"fixture-model",
                "max_retries":0, "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"gate", "event":"stop", "mode":"sync", "timeout_s":5.0,
                "url":format!("http://{}/gate", hook.local_addr().unwrap()),
                "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))}, "on_failure":"fail"}],
        });
        let receipt = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"seed",
            "input":{"kind":"message", "text":"run the fixture"}, "config":config,
        }), StatusCode::OK).await;
        assert_eq!(receipt, json!({"status":"accepted", "request_id":"seed"}));
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "the first answer owed the tests").await;
        let (stream, _, auth, stop) = receive(&hook).await;
        assert_eq!(auth.as_deref(), Some(&*format!("Bearer {BEARER}")));
        let event_id = stop["event_id"].as_str().filter(|id| !id.trim().is_empty()).unwrap();
        let run: String = engine.database.query_row(
            "SELECT run_id FROM journal WHERE session_id=?1 AND agent_id=?2 AND type='run.started'",
            params![session, AGENT], |row| row.get(0),
        ).unwrap();
        assert_eq!(stop, json!({
            "event":"stop", "event_id":event_id, "session_id":session, "agent_id":AGENT,
            "payload":{"last_assistant_text":"the first answer owed the tests"},
        }));
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"veto","text":"the tests have not run yet, run them first"}).to_string()).await;
        // The vetoed end continues: the notice is read by the next intake and the
        // model answers again before the next stop callback permits the end.
        let (stream, _, _, second) = receive(&model).await;
        let wire = second.to_string();
        let notice = wire.find("the tests have not run yet, run them first").unwrap();
        let title = wire.find("End Vetoed").unwrap();
        assert!(title < notice, "the vetoed notice reaches the model");
        complete_model(stream, "").await;
        let (stream, _, _, next_stop) = receive(&hook).await;
        let next_event_id = next_stop["event_id"].as_str().filter(|id| !id.trim().is_empty()).unwrap();
        assert_ne!(next_event_id, event_id);
        assert_eq!(next_stop, json!({
            "event":"stop", "event_id":next_event_id, "session_id":session, "agent_id":AGENT,
            "payload":{"last_assistant_text":"the first answer owed the tests"},
        }));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        let end = engine.wait_ended(session, Some(&run)).await;
        assert_eq!(end["outcome"], "completed");
        assert_eq!(end["stop_reason"]["kind"], "model_completed");
        let notices: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND run_id=?2
             AND type='input.received' AND source_key = ?3",
            params![session, run, format!("hook:gate:{run}:1")], |row| row.get(0),
        ).unwrap();
        assert_eq!(notices, 1, "the veto wrote exactly one notice for its step");
        assert_eq!(engine.database.query_row(
            "SELECT count(*) FROM inbox", [], |row| row.get::<_, i64>(0)
        ).unwrap(), 0, "every notice was read before the terminal");
        let fresh = engine.post("/sessions/create", json!({
            "request_id":"no-assistant-text", "main_agent_id":AGENT,
        }), StatusCode::OK).await;
        let fresh = fresh["session_id"].as_str().unwrap();
        engine.post("/sessions/inputs/submit", json!({
            "session_id":fresh, "request_id":"empty-reply",
            "input":{"kind":"message", "text":"run the empty response fixture"}, "config":config,
        }), StatusCode::OK).await;
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "").await;
        let (stream, _, _, stop) = receive(&hook).await;
        assert_eq!(stop["payload"], json!({"last_assistant_text":null}));
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        assert_eq!(engine.wait_ended(fresh, None).await["outcome"], "completed");
        engine.stop().await;
    }).await.expect("stop hook HTTP fixture completed within budget");
}

/// The node's R-4 record, as the readiness probe delivers it.
async fn run_diagnostics(engine: &Engine) -> Value {
    let response = engine.http.get(format!("{}/readyz", engine.origin)).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    body["diagnostics"]["run_diagnostics"].clone()
}

/// K-13 leaves the stop-check fault on the in-process readiness probe, not in
/// the journal. The user-stop transaction commits `run.ended` before the
/// driver observes the cancelled callback and records that fault, so a single
/// read can still show an empty counter. Poll the probe until it matches.
/// The budget is an order of magnitude past the hint-and-record path.
async fn wait_for_run_diagnostics(engine: &Engine, expected: &Value) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let observed = run_diagnostics(engine).await;
        if &observed == expected || Instant::now() >= deadline {
            return observed;
        }
        sleep(Duration::from_millis(50)).await;
    }
}

/// R-4 (HK-14 `pass`, K-13): a `stop` handler vetoes the end, the veto notice cannot be
/// written and the handler declared `on_failure: pass`. The end goes through with no veto
/// fact, and the fault that would otherwise be silent reaches the node's diagnostic channel
/// through `RunTools::report_diagnostic`, where the readiness probe shows it.
// @proves HK-14 HK-06
#[tokio::test]
async fn an_unwritable_veto_notice_under_pass_ends_the_run_and_reports_a_diagnostic() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        assert_eq!(
            run_diagnostics(&engine).await,
            json!([
                {"kind":"stop_gate_fault","count":0,"last_reason":null},
                {"kind":"stop_notice_write_failed","count":0,"last_reason":null},
            ]),
            "a fresh node reports no engine diagnostic"
        );
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model", "provider":"openai-responses", "name":"fixture-model",
                "max_retries":0, "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"gate", "event":"stop", "mode":"sync", "timeout_s":5.0,
                "url":format!("http://{}/gate", hook.local_addr().unwrap()),
                "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))}, "on_failure":"pass"}],
        });
        let receipt = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"seed",
            "input":{"kind":"message", "text":"run the fixture"}, "config":config,
        }), StatusCode::OK).await;
        assert_eq!(receipt, json!({"status":"accepted", "request_id":"seed"}));
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "the answer the gate will veto").await;
        // The veto is a real one: the handler answers while the Run is parked at its stop.
        let (stream, _, _, _) = receive(&hook).await;
        // A second, writable connection to the same database refuses the notice row only.
        let writer = Connection::open(dir.path().join("engine.db")).unwrap();
        writer.busy_timeout(Duration::from_secs(5)).unwrap();
        writer.execute_batch(
            "CREATE TRIGGER refuse_veto_notice BEFORE INSERT ON inbox
             WHEN NEW.kind = 'system_notice'
             BEGIN SELECT RAISE(ABORT, 'fixture refuses the veto notice'); END;",
        ).unwrap();
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            &json!({"action":"veto","text":"the fixture wants the end held"}).to_string()).await;

        let end = engine.wait_ended(session, None).await;
        // `pass` lets the end through: the Run completes, and no model step followed the veto.
        assert_eq!(end["outcome"], "completed", "{end}");
        assert_eq!(end["stop_reason"]["kind"], "model_completed", "{end}");
        let notices: i64 = engine.database.query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND kind = 'system_notice'",
            params![session], |row| row.get(0),
        ).unwrap();
        assert_eq!(notices, 0, "no veto fact was written, so none is left behind");
        let steps: i64 = engine.database.query_row(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'step.started'",
            params![session], |row| row.get(0),
        ).unwrap();
        assert_eq!(steps, 1, "the unwritten veto did not continue the Run");
        let hook_calls = engine.post("/sessions/hooks/diagnostics/read",
            json!({"session_id":session,"agent_id":AGENT}), StatusCode::OK).await;
        assert_eq!(hook_calls["hook_diagnostics"], json!([{
            "timing":"stop", "id":"gate", "call_count":1,
            "failure_count":0, "last_failure_reason":null,
        }]), "the handler answered; only its notice write failed");

        // The fault is observable: the node's diagnostic counters name the kind and a fixed reason.
        let diagnostics = run_diagnostics(&engine).await;
        assert_eq!(diagnostics, json!([
            {"kind":"stop_gate_fault","count":0,"last_reason":null},
            {"kind":"stop_notice_write_failed","count":1,"last_reason":"store error"},
        ]));
        let wire = diagnostics.to_string();
        for private in [BEARER, "the fixture wants the end held", "fixture refuses the veto notice"] {
            assert!(!wire.contains(private), "a diagnostic never carries configured or hook content");
        }
        writer.execute_batch("DROP TRIGGER refuse_veto_notice").unwrap();
        engine.stop().await;
    }).await.expect("unwritable veto notice fixture completed within budget");
}

/// R-4 (K-13 "留出错信号"): the stop check itself fails — here the user stops the Run while
/// the `stop` handler is still answering, which interrupts the gate's own callback. The kernel
/// treats that as permission to end and does not make it a durable fact, so the Runtime hands
/// it to the assembly through `RunTools::report_diagnostic`; the readiness probe shows it.
// @proves K-13
#[tokio::test]
async fn a_failed_stop_check_ends_the_run_and_reports_a_diagnostic() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::start(dir.path()).await;
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hook = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let created = engine.post("/sessions/create", json!({"request_id":"create", "main_agent_id":AGENT}), StatusCode::OK).await;
        let session = created["session_id"].as_str().unwrap();
        let config = json!({
            "agent":{"name":"assistant", "model_policy":{"model_id":"fixture-model"}, "tools":[]},
            "models":[{"id":"fixture-model", "provider":"openai-responses", "name":"fixture-model",
                "max_retries":0, "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "permission":{"preset":"readonly"},
            "hooks":[{"id":"gate", "event":"stop", "mode":"sync", "timeout_s":30.0,
                "url":format!("http://{}/gate", hook.local_addr().unwrap()),
                "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))}, "on_failure":"pass"}],
        });
        let receipt = engine.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"seed",
            "input":{"kind":"message", "text":"run the fixture"}, "config":config,
        }), StatusCode::OK).await;
        assert_eq!(receipt, json!({"status":"accepted", "request_id":"seed"}));
        let (stream, _, _, _) = receive(&model).await;
        complete_model(stream, "the answer").await;
        // The gate is genuinely open: the handler received its callback and has not answered.
        let (stream, _, _, stop) = receive(&hook).await;
        assert_eq!(stop["event"], "stop");
        let run: String = engine.database.query_row(
            "SELECT run_id FROM journal WHERE session_id=?1 AND agent_id=?2 AND type='run.started'",
            params![session, AGENT], |row| row.get(0),
        ).unwrap();
        let stopped = engine.post("/sessions/stop",
            json!({"session_id":session, "run_id":run}), StatusCode::OK).await;
        assert_eq!(stopped["status"], "accepted");

        let end = engine.wait_ended(session, Some(&run)).await;
        assert_eq!(end["outcome"], "interrupted", "{end}");
        assert_eq!(end["stop_reason"]["kind"], "user_stopped", "{end}");
        // A failed stop check is a signal, not a veto: no handler answered, so no notice exists.
        let notices: i64 = engine.database.query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND kind = 'system_notice'",
            params![session], |row| row.get(0),
        ).unwrap();
        assert_eq!(notices, 0);
        let expected = json!([
            {"kind":"stop_gate_fault","count":1,"last_reason":"lease lost"},
            {"kind":"stop_notice_write_failed","count":0,"last_reason":null},
        ]);
        assert_eq!(wait_for_run_diagnostics(&engine, &expected).await, expected);
        reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        engine.stop().await;
    }).await.expect("failed stop check fixture completed within budget");
}
