//! The built-in WaitMailbox through real Engine, model HTTP, and SQLite boundaries.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    convert::Infallible,
    fs,
    process::Stdio,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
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
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};

const BUDGET: Duration = Duration::from_secs(30);
const PRODUCT: &str = "fixture-mailbox";
const FOLLOWUP: &str = "Synthetic reply already received while the first model call is open";
const TOOL: &str = "WaitMailbox";

struct Fixture {
    database: Connection,
    child: Child,
    config_path: std::path::PathBuf,
    _dir: TempDir,
    url: String,
    client: Client,
    token: String,
}

impl Fixture {
    async fn start() -> Self {
        Self::start_with_max_active_runs(None).await
    }

    async fn start_with_max_active_runs(max_active_runs: Option<usize>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("mailbox.db");
        let config = dir.path().join("fixture.json");
        let mut settings = json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM},
            "components":{"store":{"type":"sqlite","config":{"path":database}}, "message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        });
        if let Some(limit) = max_active_runs {
            settings["server"]["max_active_runs"] = json!(limit);
        }
        fs::write(&config, settings.to_string()).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment())
            .current_dir(dir.path())
            .arg("--config")
            .arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated single Engine");
        let mut announcement = String::new();
        timeout(
            BUDGET,
            BufReader::new(child.stdout.take().unwrap()).read_line(&mut announcement),
        )
        .await
        .unwrap()
        .unwrap();
        let url = announcement
            .trim_end()
            .strip_prefix("Engine started: ")
            .expect("Engine listener")
            .to_owned();
        let client = Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .timeout(BUDGET)
            .build()
            .unwrap();
        let registered = client
            .post(format!("{url}/v1/products"))
            .json(&json!({"name":"WaitMailbox fixture","product_id":PRODUCT}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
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
        let input = format!("{header}.{claims}");
        let token = format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(
                SigningKey::<Sha256>::new(key)
                    .sign(input.as_bytes())
                    .to_bytes()
            )
        );
        let database =
            Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        Self {
            database,
            child,
            config_path: config,
            _dir: dir,
            url,
            client,
            token,
        }
    }

    async fn post(&self, path: &str, data: Value) -> Value {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(&self.token)
            .json(&data)
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "{path}: {:?}", body["error"]);
        body
    }

    async fn session(&self, request_id: &str) -> String {
        self.post(
            "/sessions/create",
            json!({"main_agent_id":"m","request_id":request_id}),
        )
        .await["session_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn send(&self, session: &str, request_id: &str, text: &str, config: &Value) {
        let receipt = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":request_id,"input":{"kind":"message","text":text},"config":config,
        })).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":request_id}));
    }

    fn journal(&self, session: &str) -> Vec<(String, String)> {
        self.database
            .prepare_cached(
                "SELECT type, content FROM journal WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq",
            )
            .unwrap()
            .query_map([session], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    async fn completed(&self, session: &str) -> Vec<(String, Value)> {
        timeout(BUDGET, async {
            loop {
                let rows = self.journal(session);
                if rows.iter().any(|(kind, _)| kind == "run.ended") {
                    let rows: Vec<_> = rows
                        .into_iter()
                        .map(|(kind, content)| (kind, serde_json::from_str(&content).unwrap()))
                        .collect();
                    assert_eq!(fact(&rows, "run.ended").1["outcome"], "completed");
                    return rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Run did not persist its terminal fact")
    }

    async fn stop(mut self) {
        self.child
            .stdin
            .take()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(BUDGET, self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }

    /// The node's own count of in-flight Run advancement tasks, as the readiness probe reports it.
    async fn active_advancements(&self) -> u64 {
        let progress = self.readiness_diagnostics().await;
        progress["active_advancements"]
            .as_u64()
            .expect("the readiness diagnostics report in-flight advancements")
    }

    async fn readiness_diagnostics(&self) -> Value {
        let response = self
            .client
            .get(format!("{}/readyz", self.url))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["ok"], true);
        body["diagnostics"].clone()
    }
}

struct Model {
    url: String,
    turns: mpsc::Receiver<Turn>,
    task: JoinHandle<()>,
}

struct Turn {
    request: Value,
    response: oneshot::Sender<String>,
}

impl Model {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (sender, turns) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let sender = sender.clone();
                let _ = http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |request| receive(request, sender.clone())),
                    )
                    .await;
            }
        });
        Self { url, turns, task }
    }

    async fn next(&mut self) -> Turn {
        timeout(BUDGET, self.turns.recv())
            .await
            .expect("model HTTP request")
            .unwrap()
    }

    fn config(&self, tools: &[&str]) -> Value {
        json!({
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":tools},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":self.url,"timeout_s":30,"max_retries":0}],
            "permission":{"preset":"workspace_default"},
        })
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn receive(
    request: Request<Incoming>,
    sender: mpsc::Sender<Turn>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    assert_eq!(request.uri().path(), "/v1/responses");
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let (response, events) = oneshot::channel();
    sender
        .send(Turn {
            request: serde_json::from_slice(&body).unwrap(),
            response,
        })
        .await
        .ok()
        .expect("fixture captures this request");
    let body = events.await.expect("fixture answers this request");
    Ok(Response::builder()
        .header("content-type", "text/event-stream")
        .body(Full::new(Bytes::from(body)))
        .unwrap())
}

impl Turn {
    fn call(self, calls: &[(&str, &str)]) {
        let events = calls
            .iter()
            .enumerate()
            .map(|(index, (id, arguments))| {
                event(
                    "response.output_item.done",
                    json!({"output_index":index,"item":{
                        "type":"function_call","call_id":id,"name":TOOL,"arguments":arguments,
                    }}),
                )
            })
            .collect::<String>();
        self.respond(events);
    }

    fn finish(self) {
        self.respond(event("response.output_text.delta", json!({"delta":"Done"})));
    }

    fn respond(self, mut events: String) {
        events.push_str(&event(
            "response.completed",
            json!({"response":{"status":"completed"}}),
        ));
        self.response.send(events).unwrap();
    }
}

fn event(kind: &str, mut payload: Value) -> String {
    payload["type"] = json!(kind);
    format!("event: {kind}\ndata: {payload}\n\n")
}

fn fact<'a>(rows: &'a [(String, Value)], kind: &str) -> (usize, &'a Value) {
    let mut matches = rows.iter().enumerate().filter(|(_, (row, _))| row == kind);
    let (index, (_, body)) = matches
        .next()
        .unwrap_or_else(|| panic!("missing {kind} fact"));
    assert!(matches.next().is_none(), "multiple {kind} facts");
    (index, body)
}

fn tool_output<'a>(request: &'a Value, call_id: &str) -> &'a str {
    request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .expect("model received the tool result")
}

fn result_json(request: &Value) -> Value {
    let output = tool_output(request, "wait");
    serde_json::from_str(
        output
            .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body))
            .unwrap()
            .strip_suffix("</tool-result>")
            .unwrap(),
    )
    .unwrap()
}

/// BL-13. `resolved` says one thing: the inbox was updated, and the message
/// read in next is the new message. It names no kind and no sender.
fn assert_resolved_hint(hint: &str) {
    assert_eq!(hint, "The inbox has been updated. The message read in next is the new message.");
}

fn assert_immediate(rows: &[(String, Value)], arguments: &Value, result: &Value) -> usize {
    let (dispatch, payload) = fact(rows, "tool.dispatched");
    assert_eq!(payload["call_id"], "wait");
    assert_eq!(payload["arguments_source"], "model_call");
    assert!(payload.get("arguments").is_none());
    let (_, proposal) = rows[..dispatch].iter().rev()
        .find(|(kind, _)| kind == "model.call")
        .expect("a model proposal precedes the dispatch");
    let proposal = proposal["message"]["tool_calls"].as_array().unwrap().iter()
        .find(|call| call["id"] == payload["call_id"])
        .expect("the dispatch references the wait call");
    assert_eq!(&proposal["arguments"], arguments);
    assert_eq!(payload["allow_basis"]["source"], "readonly");
    let (end, payload) = fact(rows, "tool.ended");
    assert!(dispatch < end);
    assert_eq!(payload["call_id"], "wait");
    assert_eq!(payload["outcome"], "completed");
    assert_eq!(
        &serde_json::from_str::<Value>(payload["message"]["content"].as_str().unwrap()).unwrap(),
        result
    );
    assert!(
        !rows
            .iter()
            .any(|(kind, _)| kind == "wait.started" || kind == "wait.ended")
    );
    end
}

fn assert_undispatched(rows: &[(String, Value)]) {
    assert!(!rows.iter().any(|(kind, _)| matches!(
        kind.as_str(),
        "tool.dispatched" | "wait.started" | "approval.started"
    )));
}

// @proves EW-01
#[tokio::test]
async fn one_active_run_slot_defers_the_next_session_until_completion() {
    let fixture = Fixture::start_with_max_active_runs(Some(1)).await;
    let mut first_model = Model::start().await;
    let mut second_model = Model::start().await;
    let first_session = fixture.session("slot-first").await;
    let second_session = fixture.session("slot-second").await;
    fixture.send(&first_session, "first", "Hold the slot", &first_model.config(&[])).await;
    let first_turn = first_model.next().await;

    fixture.send(&second_session, "second", "Wait for the slot", &second_model.config(&[])).await;
    // A separate Model listener ensures that the first blocked response cannot
    // itself prevent the receiver from seeing an unexpected second request.
    assert!(timeout(Duration::from_millis(1_200), second_model.turns.recv()).await.is_err());
    assert!(!fixture.journal(&second_session).iter().any(|(kind, _)| kind == "run.started"));

    first_turn.finish();
    second_model.next().await.finish();
    fixture.completed(&first_session).await;
    fixture.completed(&second_session).await;
    fixture.stop().await;
}

// @scenario execution-workers-config-reload@62e7e05998456e69
#[tokio::test]
async fn rewriting_the_concurrency_limit_on_disk_does_not_change_the_live_node() {
    let fixture = Fixture::start_with_max_active_runs(Some(1)).await;
    let mut first_model = Model::start().await;
    let mut second_model = Model::start().await;
    let first_session = fixture.session("reload-first").await;
    let second_session = fixture.session("reload-second").await;

    // Barrier 1: the first Run reached the model and therefore holds the only slot.
    fixture.send(&first_session, "first", "Hold the slot", &first_model.config(&[])).await;
    let first_turn = first_model.next().await;
    timeout(BUDGET, async {
        while fixture.active_advancements().await != 1 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the first Run must occupy one advancement slot");

    // Rewrite the on-disk limit while the node is live. Only a restart may pick it up.
    let mut disk = fs::read_to_string(&fixture.config_path).unwrap();
    assert!(disk.contains("\"max_active_runs\":1"), "fixture starts at one slot");
    disk = disk.replace("\"max_active_runs\":1", "\"max_active_runs\":4");
    fs::write(&fixture.config_path, &disk).unwrap();
    let rewritten: Value = serde_json::from_str(&disk).unwrap();
    assert_eq!(rewritten["server"]["max_active_runs"], 4, "the file on disk now says four");

    // Barrier 2: the second message is durably admitted and its wake hint is published.
    fixture.send(&second_session, "second", "Wait for the slot", &second_model.config(&[])).await;
    assert_eq!(
        fixture.active_advancements().await,
        1,
        "the live node still advances at most one Run"
    );
    assert!(
        !fixture.journal(&second_session).iter().any(|(kind, _)| kind == "run.started"),
        "the second Run must not start while the startup limit is still in force"
    );

    // Barrier 3: give a node that had wrongly re-read the limit a full chance to dispatch.
    // Patrol runs every second and reads the dispatcher's capacity; two observed rounds
    // after the hint was published prove the slot count stayed at its startup value.
    let rounds_at_hint = fixture.readiness_diagnostics().await["patrol_rounds"]
        .as_u64()
        .expect("the readiness diagnostics report patrol rounds");
    timeout(BUDGET, async {
        loop {
            let progress = fixture.readiness_diagnostics().await;
            let started = fixture
                .journal(&second_session)
                .iter()
                .any(|(kind, _)| kind == "run.started");
            assert!(
                progress["active_advancements"].as_u64().unwrap() <= 1,
                "the live node must never exceed its startup limit: {progress}"
            );
            assert!(!started, "the second Run started before the first released its slot");
            if progress["patrol_rounds"].as_u64().unwrap() >= rounds_at_hint + 2 {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("patrol kept running while the slot was held");

    // Barrier 4: release the slot; the second Run then starts and both reach a terminal fact.
    first_turn.finish();
    second_model.next().await.finish();
    fixture.completed(&first_session).await;
    fixture.completed(&second_session).await;
    timeout(BUDGET, async {
        while fixture.active_advancements().await != 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both Runs released their slots");
    fixture.stop().await;
}

// @proves A-06 A-07 BL-12 BL-13 BL-22 TL-15 M-11
// @scenario mailbox-immediate-outcomes@a1e7e315b66b3564
// @scenario wait-mailbox-gates@05a80d257b3a10dd
// @scenario mailbox-optional-label-no-source@5fd28e02fcd236aa
// @scenario journal-order-and-fields@2728028b20bbd983
// @scenario delegation-inflight-boundaries@745844b76ee5dc89
// @scenario mid-run-user-intake@6a53c8ac9be38058
#[tokio::test]
async fn completes_ready_and_no_source_through_the_local_runtime() {
    let fixture = Fixture::start().await;
    let mut model = Model::start().await;

    let session = fixture.session("no-source").await;
    let mut full_inventory = model.config(&[]);
    // TL-37: omit `tools` so the role's full built-in set loads.
    full_inventory["agent"]
        .as_object_mut()
        .unwrap()
        .remove("tools");
    fixture
        .send(&session, "initial", "Use the built-in inbox wait", &full_inventory)
        .await;
    let first = model.next().await;
    let tools = first.request["tools"].as_array().unwrap();
    let names: Vec<_> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    // TL-05: the default inventory includes ordinary device tools even without a
    // workspace and excludes both experimental tools.
    assert_eq!(
        names,
        [
            "Read",
            "List",
            "Glob",
            "Grep",
            "apply_patch",
            "CopyFile",
            TOOL,
            "SendSubagentMessage",
            "StopSubagent",
            "ListSubagents",
            "SubagentStatus",
            "Bash",
            "Skill",
        ],
    );
    assert_eq!(tools.iter().find(|t| t["name"] == "apply_patch").unwrap()["type"], "custom");
    let wait_tool = tools.iter().find(|tool| tool["name"] == TOOL).unwrap();
    let parameters = &wait_tool["parameters"];
    let keys: Vec<_> = parameters["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(keys, ["wait_for", "timeout_ms"]);
    assert_eq!(parameters["properties"]["wait_for"]["maxLength"], 20);
    assert_eq!(parameters["properties"]["timeout_ms"]["minimum"], 5_000);
    assert_eq!(parameters["properties"]["timeout_ms"]["maximum"], 900_000);
    assert_eq!(parameters["required"], json!(["timeout_ms"]));
    assert_eq!(parameters["additionalProperties"], false);
    // BL-12: the description must say that a resolved result does not mean
    // the awaited source has replied (BL-13), or the model reads it as such.
    let description = wait_tool["description"].as_str().unwrap();
    // BL-12: the description teaches the reading — the message read in right
    // after the result is the one that ended the wait, whatever its kind.
    for fragment in ["read in right after", "ended the wait", "whatever its kind"] {
        assert!(description.contains(fragment), "BL-12: WaitMailbox description must teach {fragment:?}: {description}");
    }
    assert!(
        !description.contains("does not mean the awaited source has replied"),
        "BL-12: the description gives the fact, not a warning: {description}"
    );
    first.call(&[("wait", r#"{"timeout_ms":5000}"#)]);
    let later = model.next().await;
    let skipped = result_json(&later.request);
    assert_eq!(skipped["status"], "skipped");
    assert_eq!(skipped["reason"], "no_waitable_source");
    assert!(
        skipped["hint"]
            .as_str()
            .is_some_and(|text| !text.is_empty())
    );
    later.finish();
    assert_immediate(
        &fixture.completed(&session).await,
        &json!({"timeout_ms":5000}),
        &skipped,
    );

    let session = fixture.session("ready").await;
    let config = model.config(&[TOOL]);
    fixture
        .send(&session, "initial", "Use the built-in inbox wait", &config)
        .await;
    let first = model.next().await;
    assert!(!first.request.to_string().contains(FOLLOWUP));
    fixture
        .send(&session, "ready-message", FOLLOWUP, &config)
        .await;
    first.call(&[(
        "wait",
        r#"{"wait_for":"等待支付接口调研结果","timeout_ms":900000}"#,
    )]);
    let later = model.next().await;
    let resolved = result_json(&later.request);
    assert_eq!(resolved["status"], "resolved");
    assert_eq!(resolved.as_object().unwrap().len(), 2);
    assert_resolved_hint(resolved["hint"].as_str().expect("BL-13: resolved carries a hint"));
    assert!(!tool_output(&later.request, "wait").contains(FOLLOWUP));
    let followup_wire = later.request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["role"] == "user" && item["content"].to_string().contains(FOLLOWUP))
        .expect("the model request carries the follow-up user message");
    // M-11: a user message read at a step boundary of an already-started Run
    // carries the producer-declared mid-run flag; the run-opening message
    // ("Use the built-in inbox wait") does not.
    let wire = followup_wire["content"].as_str().unwrap();
    assert!(wire.starts_with("<user received_at=") && wire.contains(" mid_run=\"true\""),
        "mid-run input must declare itself on the envelope: {wire}");
    assert!(
        !later.request["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["role"] == "user"
                && item["content"].to_string().contains("Use the built-in inbox wait")
                && item["content"].to_string().contains("mid_run")),
        "the run-opening input must not carry the mid-run flag"
    );
    later.finish();
    let rows = fixture.completed(&session).await;
    let ended = assert_immediate(
        &rows,
        &json!({"wait_for":"等待支付接口调研结果","timeout_ms":900000}),
        &resolved,
    );
    let followup = rows
        .iter()
        .position(|(kind, payload)| {
            kind == "input.received" && payload["request_id"] == "ready-message"
        })
        .expect("the normal step boundary read the message");
    // M-11: the journal fact's embedded message list carries the same
    // producer-declared timing flag the model wire carried.
    let received = &rows[followup].1;
    assert_eq!(received["messages"][0]["mid_run"], json!(true));
    assert!(
        !rows.iter().any(|(kind, payload)| {
            kind == "input.received" && payload["request_id"] == "initial"
                && payload["messages"][0].get("mid_run").is_some_and(|v| *v == json!(true))
        }),
        "the run-opening intake must not carry the mid-run flag"
    );
    assert!(
        ended < followup,
        "the inbox body must remain unread until the tool settles"
    );
    fixture.stop().await;
}

// @proves BL-14 TL-31 PM-05
// @scenario permission-midrun-and-stop@3413259a2f767056
// @scenario orchestration-rejects@cfef7db57c2a3156
#[tokio::test]
async fn validates_wait_arguments_and_enforces_the_configured_tool_allowlist() {
    let fixture = Fixture::start().await;
    let mut model = Model::start().await;
    let session = fixture.session("invalid").await;
    fixture
        .send(
            &session,
            "initial",
            "Return invalid calls",
            &model.config(&[TOOL]),
        )
        .await;
    model.next().await.call(&[
        ("missing", r#"{"wait_for":"waiting"}"#),
        ("small", r#"{"timeout_ms":4999}"#),
        ("large", r#"{"timeout_ms":900001}"#),
        ("fraction", r#"{"timeout_ms":5000.0}"#),
        ("wrong-shape", r#"[5000]"#),
        ("label-type", r#"{"timeout_ms":5000,"wait_for":null}"#),
        (
            "label-length",
            r#"{"timeout_ms":5000,"wait_for":"界界界界界界界界界界界界界界界界界界界界界"}"#,
        ),
        (
            "extra",
            r#"{"timeout_ms":5000,"extra":"opaque-fixture-marker"}"#,
        ),
    ]);
    let later = model.next().await;
    for (call, diagnostic) in [
        ("missing", "arguments.timeout_ms [required]"),
        ("small", "arguments.timeout_ms [minimum]"),
        ("large", "arguments.timeout_ms [maximum]"),
        ("fraction", "arguments.timeout_ms [type]"),
        ("wrong-shape", "JSON object"),
        ("label-type", "arguments.wait_for [type]"),
        ("label-length", "arguments.wait_for [maxLength]"),
        ("extra", "[additionalProperties]"),
    ] {
        let result = tool_output(&later.request, call);
        assert!(result.contains(diagnostic), "{call}: {result}");
        assert!(result.contains("was not dispatched"), "{call}: {result}");
        assert!(!result.contains("opaque-fixture-marker"));
    }
    later.finish();
    let rows = fixture.completed(&session).await;
    assert_undispatched(&rows);
    let ends: Vec<_> = rows
        .iter()
        .filter(|(kind, _)| kind == "tool.ended")
        .collect();
    assert_eq!(ends.len(), 8);
    for (_, payload) in ends {
        assert_eq!(payload["outcome"], "failed");
        assert_eq!(payload["message"]["outcome"], "invalid_params");
    }

    let session = fixture.session("excluded").await;
    fixture
        .send(
            &session,
            "initial",
            "Return an undeclared call",
            &model.config(&["Read"]),
        )
        .await;
    let first = model.next().await;
    assert!(
        first.request["tools"]
            .as_array()
            .is_none_or(|tools| { tools.iter().all(|tool| tool["name"] != TOOL) })
    );
    first.call(&[("wait", r#"{"timeout_ms":5000}"#)]);
    let later = model.next().await;
    assert!(!tool_output(&later.request, "wait").contains("no_waitable_source"));
    later.finish();
    let rows = fixture.completed(&session).await;
    assert_undispatched(&rows);
    let (_, payload) = fact(&rows, "tool.ended");
    assert_eq!(payload["outcome"], "denied");
    assert_eq!(payload["deny_basis"]["source"], "tool_registry");

    let session = fixture.session("rule-denied").await;
    let mut config = model.config(&[TOOL]);
    config["permission"] = json!({
        "preset":"readonly_deny",
        "rules":[{"tools":TOOL,"decision":"deny"}],
    });
    fixture
        .send(&session, "initial", "Try to wait", &config)
        .await;
    let first = model.next().await;
    assert_eq!(first.request["tools"][0]["name"], TOOL);
    first.call(&[("wait", r#"{"timeout_ms":5000}"#)]);
    let later = model.next().await;
    assert!(tool_output(&later.request, "wait").contains("permission rule denies"));
    later.finish();
    let rows = fixture.completed(&session).await;
    assert_undispatched(&rows);
    let (_, payload) = fact(&rows, "tool.ended");
    assert_eq!(payload["outcome"], "denied");
    assert_eq!(payload["deny_basis"]["source"], "rule");

    // PM-11: the author-supplied explanation reaches both the model and journal.
    let reason = "Wait for the user in the conversation instead.";
    let session = fixture.session("rule-denied-with-reason").await;
    config["permission"]["rules"][0]["reason"] = json!(reason);
    fixture.send(&session, "initial", "Try to wait", &config).await;
    let first = model.next().await;
    assert_eq!(first.request["tools"][0]["name"], TOOL);
    first.call(&[("wait", r#"{"timeout_ms":5000}"#)]);
    let later = model.next().await;
    assert!(tool_output(&later.request, "wait").contains(reason));
    later.finish();
    let rows = fixture.completed(&session).await;
    assert_undispatched(&rows);
    let (_, payload) = fact(&rows, "tool.ended");
    assert_eq!(payload["outcome"], "denied");
    assert_eq!(payload["deny_basis"]["reason"], reason);
    fixture.stop().await;
}
