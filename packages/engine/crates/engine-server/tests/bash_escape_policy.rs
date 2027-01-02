#![cfg(target_os = "macos")]
//! An authorized Bash sandbox escape, end to end on the installed Device.
//!
//! Model → judgement → approval → the installed Device → the model. One test proves three things
//! the Engine's own journal cannot show, because `tool.dispatched` deliberately keeps the sandbox
//! policy out of the public dispatch row (it stays in `approval.started`):
//!
//! 1. **What the Device really receives.** The session declares non-empty path rules, yet the
//!    command an approval released runs with *no* sandbox policy: it writes outside `{workspace}`
//!    and reads the path the session denied. The policy is told apart by the Device's own
//!    behaviour, not by reading a log.
//! 2. **A pending approval frozen in the old shape** (escape that still carried the session's deny
//!    lists) resumes as exactly that frozen policy: it is validated whole and run unchanged, never
//!    widened into the no-policy shape without a fresh approval.
//! 3. **An explicit tool rule still refuses** the same command the approval let through.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

use std::{
    fs,
    path::Path,
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full};
use hyper::{Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use reqwest::Client;
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::Mutex,
    task::JoinHandle,
    time::{sleep, timeout},
};

const PRODUCT: &str = "bash-escape-fixture";
const DEADLINE: Duration = Duration::from_secs(35);
const ESCAPE_REASON: &str = "the marker must land outside the writable scope";

/// The escaped command at stake. It matches no permission rule, so whether it may leave the sandbox
/// is decided by the approval alone (its twin in the run names a `deny` rule and is refused by it).
const ESCAPED_COMMAND: &str = "printf escaped > ../escape-marker; /bin/cat private-fixture > ../read-marker 2>/dev/null; printf done";

// @scenario sandbox-capability-none@f42ceb3a1177b18c
// @scenario sandbox-permission-layers@1603dec01b4b8412
// @scenario sandbox-writable-scope@2100ed423a4144e2
// @proves DV-12
// DV-12 here, on the installed Seatbelt device: a non-empty `sandbox_escape_reason` is "unsure" and
// parks on an approval that shows the model's reason; the approval sends no sandbox policy and no
// sandbox paths for that one command, so the session's read/write denies are not its sandbox input;
// an explicit rule `deny` still refuses. Not covered by this test: the Windows `write_denied` refusal
// and the host's `scope.deny_roots` (neither exists on this host).
#[tokio::test]
async fn an_approved_escape_runs_with_no_sandbox_policy_a_frozen_old_shape_runs_as_frozen_and_a_rule_still_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    fs::write(cwd.join("private-fixture"), "synthetic restricted bytes").unwrap();
    // The Device itself permits leaving the sandbox; whether this call may is the permission's call.
    let engine = Engine::start(&root, true).await;
    let db = open_db(&root);

    // ---------------------------------------------------------------- 1. approved → no policy on the wire
    // The escaped command matches no rule. Its twin below names a `deny` rule and is refused by it.
    let model = Model::start(vec![
        ("escape", json!({"intent":"write the escape marker","command":ESCAPED_COMMAND,"sandbox_escape_reason":ESCAPE_REASON})),
        ("rule-denied", json!({"command":"printf denied > deny-marker"})),
    ]).await;
    let session = engine.run(&model, &root, &cwd, "approved-escape").await;
    let started = until(|| fact(&db, &session, "approval.started")).await;
    assert_eq!(started["reviewer"], "user");
    assert_eq!(started["reason"]["code"], "sandbox_escape");
    assert_eq!(started["reason"]["escalated"], true);
    assert_eq!(started["reason"]["verdict"], "ask");
    assert_eq!(started["action"]["arguments"]["sandbox_escape_reason"], ESCAPE_REASON);
    assert!(fact(&db, &session, "tool.dispatched").is_none(), "nothing runs before the approval");
    assert!(!root.join("escape-marker").exists());

    // What the approval froze is exactly what will run (PM-23: the released escape sends no policy).
    assert_eq!(started["action"]["bash_execution"]["sandbox_paths"], Value::Null);

    let block_id = &started["block_id"];
    let receipt = engine.post("/sessions/blocks/respond", json!({
        "session_id": session, "block_id": block_id,
        "response": {"kind": "approval", "decision": "approved"},
    })).await;
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    let ended = until(|| fact(&db, &session, "run.ended")).await;
    assert_eq!(ended["outcome"], "completed", "{ended}");

    // The Device's own behaviour says which policy it got. With none at all the command reaches
    // outside the workspace *and* reads the path the session's `read.deny` names.
    assert_eq!(fs::read_to_string(root.join("escape-marker")).unwrap(), "escaped", "no writable boundary was applied");
    assert_eq!(fs::read_to_string(root.join("read-marker")).unwrap(), "synthetic restricted bytes",
        "no read deny was applied: the session's path lists were not sent as sandbox input");

    // The tool result reached the model; the rule-denied twin never dispatched.
    let ended_rows = endings(&db, &session);
    let escape = ended_rows.iter().find(|row| row["call_id"] == "escape").expect("the escape ended");
    assert_eq!(escape["outcome"], "completed");
    assert_eq!(escape["message"]["content"], "done");
    let denied = ended_rows.iter().find(|row| row["call_id"] == "rule-denied").expect("the denied twin ended");
    assert_eq!(denied["outcome"], "denied");
    assert_eq!(denied["deny_basis"]["source"], "rule", "an explicit tool rule refuses the command");
    assert_eq!(denied["deny_basis"]["rule_index"], 0);
    // The rule's denial text is the Engine's fixed sentence for a rule (the rule's own `reason` is
    // not the model-visible text in this code base); what matters here is *who* refused.
    assert_eq!(denied["message"]["content"], "A permission rule denies this Bash call.");
    assert!(!cwd.join("deny-marker").exists(), "a rule denial runs nothing");
    let dispatched: i64 = db.query_row(
        "SELECT COUNT(*) FROM journal WHERE type='tool.dispatched' AND json_extract(content,'$.call_id')='rule-denied'",
        [], |row| row.get(0)).unwrap();
    assert_eq!(dispatched, 0, "a rule denial never reaches the Device");

    // ---------------------------------------------------------------- 2. a pending approval frozen in the OLD shape
    // Before this change an escape approval froze `{apply_sandbox:true, outside_sandbox:true,
    // sandbox_paths:{...the session's deny lists...}}`. Such a row may still be parked when the
    // Engine is upgraded. It is restored as exactly that policy — validated whole, never widened
    // into the no-policy shape — so the human's decision still matches what runs.
    let model = Model::start(vec![
        ("old-escape", json!({"command":ESCAPED_COMMAND,"sandbox_escape_reason":ESCAPE_REASON})),
    ]).await;
    let session = engine.run(&model, &root, &cwd, "old-shape-escape").await;
    let started = until(|| fact(&db, &session, "approval.started")).await;
    let old_shape = json!({"apply_sandbox": true, "outside_sandbox": true, "sandbox_paths": {
        "writable": [], "read_denied": [cwd.join("private-fixture").to_str().unwrap()],
    }});
    fs::remove_file(root.join("escape-marker")).unwrap();
    fs::remove_file(root.join("read-marker")).unwrap();
    seed_frozen(&db, &session, &started, &old_shape);

    let block_id = &started["block_id"];
    let receipt = engine.post("/sessions/blocks/respond", json!({
        "session_id": session, "block_id": block_id,
        "response": {"kind": "approval", "decision": "approved"},
    })).await;
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block_id}));
    let ended = until(|| fact(&db, &session, "run.ended")).await;
    assert_eq!(ended["outcome"], "completed", "{ended}");
    let ended_rows = endings(&db, &session);
    let old = ended_rows.iter().find(|row| row["call_id"] == "old-escape").expect("the old-shape escape ended");
    assert_eq!(old["outcome"], "completed", "{}", old["message"]["content"]);
    // The frozen policy is executed as frozen: the writable scope was released (the marker lands
    // outside the workspace) but the frozen read deny still holds (the private file stays unreadable).
    assert_eq!(fs::read_to_string(root.join("escape-marker")).unwrap(), "escaped", "the frozen escape released the writable scope");
    // The redirect target is created by the shell before `cat` runs; the frozen read deny then
    // makes `cat` emit nothing. Empty here, versus the private bytes in part 1, is the Device saying
    // it was given the frozen deny list — the two policies are told apart by what the Device does.
    assert_eq!(
        fs::read_to_string(root.join("read-marker")).unwrap(),
        "",
        "the frozen read deny is still enforced: an old-shape approval is run exactly as it was approved"
    );

    // ---------------------------------------------------------------- 3. nothing was re-dispatched
    for id in ["escape", "old-escape"] {
        let count: i64 = db.query_row(
            "SELECT COUNT(*) FROM journal WHERE type='tool.dispatched' AND json_extract(content,'$.call_id')=?1",
            [id], |row| row.get(0)).unwrap();
        assert_eq!(count, 1, "{id}: exactly one dispatch, never a retry with a different policy");
    }
    let _ = engine.stop().await;
}

/// The host's own authority is an independent boundary: on a Local runtime whose scope does not
/// admit unsandboxed launches, the same escape that the first test approved and ran bare is refused,
/// and nothing is dispatched. What this states, on the installed Seatbelt Device through the real
/// Engine:
///
/// - the refusal comes from the host binding (`device_binding`), not from a rule and not from the
///   model's reason: no `tool.dispatched` row exists, so the command was never handed to the Device
///   and neither of its file effects exists;
/// - it is not re-dispatched and not re-asked: the run ends on that one ending;
/// - it is about *this launch*, not about the host: a bounded command that stays inside the sandbox
///   is trusted without an approval and really runs on the same host.
///
/// Not stated here, and deliberately so: the shape "approved, then refused by the Device on
/// execution". On the Local binding the Engine settles the host boundary before an approval is
/// opened (a human is not asked to grant what the host will not honour), so that shape is reachable
/// only on the HTTP binding, where the approved no-policy request meets the Device's own
/// `PERMISSION_DENIED` — the Device half is covered by the Device's own launch-authority tests.
#[tokio::test]
async fn an_escape_is_refused_before_dispatch_by_a_local_host_that_keeps_unsandboxed_launches_out_of_scope() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    fs::write(cwd.join("private-fixture"), "synthetic restricted bytes").unwrap();
    let engine = Engine::start(&root, false).await;
    let db = open_db(&root);

    // ---------------------------------------------------------------- the escape, on the host that keeps it out of scope
    let model = Model::start(vec![
        ("escape", json!({"intent":"write the escape marker","command":ESCAPED_COMMAND,"sandbox_escape_reason":ESCAPE_REASON})),
    ]).await;
    let session = engine.run(&model, &root, &cwd, "host-refused-escape").await;
    let ended = reach(&db, &session, "the run ends on the host's refusal", || fact(&db, &session, "run.ended")).await;
    assert_eq!(ended["outcome"], "completed", "{ended}");

    // Refused, and the refusal names the host binding. It is not a failed Device operation (nothing
    // reached the Device) and not an unknown outcome.
    let ended_rows = endings(&db, &session);
    assert_eq!(ended_rows.len(), 1, "one call, one ending: {ended_rows:?}");
    let escape = &ended_rows[0];
    assert_eq!(escape["call_id"], "escape");
    assert_eq!(escape["outcome"], "denied", "{escape}");
    assert_eq!(escape["deny_basis"]["source"], "device_binding", "{escape}");
    assert_eq!(escape["deny_basis"]["decision"], "denied", "{escape}");
    assert_eq!(escape["message"]["content"], "The Local host denies leaving the Shell writable boundary.", "{escape}");

    // Never dispatched: neither file effect of the escaped command exists, on disk, for real.
    let dispatched: i64 = db.query_row(
        "SELECT COUNT(*) FROM journal WHERE type='tool.dispatched' AND json_extract(content,'$.call_id')='escape'",
        [], |row| row.get(0)).unwrap();
    assert_eq!(dispatched, 0, "the host's refusal is settled before any dispatch");
    assert!(!root.join("escape-marker").exists(), "the unsandboxed write never happened");
    assert!(!root.join("read-marker").exists(), "the unsandboxed read never happened");

    // Not turned into a question and not retried: the human is not asked to grant what this host will
    // not honour, and the one refusal is the whole story of this call.
    let approvals: i64 = db.query_row(
        "SELECT COUNT(*) FROM journal WHERE type='approval.started' AND session_id = ?1",
        [&session], |row| row.get(0)).unwrap();
    assert_eq!(approvals, 0, "the host's boundary is not converted into an approval");
    let endings_for_call: i64 = db.query_row(
        "SELECT COUNT(*) FROM journal WHERE type='tool.ended' AND session_id = ?1 AND json_extract(content,'$.call_id')='escape'",
        [&session], |row| row.get(0)).unwrap();
    assert_eq!(endings_for_call, 1, "exactly one ending: never re-dispatched with another policy");

    // ---------------------------------------------------------------- the same host still runs what stays inside the sandbox
    // A bounded command that asks for the sandbox is inside scope on every host. The installed
    // Seatbelt Device really runs it, so the refusal above was about leaving the sandbox only.
    let model = Model::start(vec![
        ("inside", json!({"intent":"write inside the workspace","command":"printf inside > inside-marker"})),
    ]).await;
    let session = engine.run(&model, &root, &cwd, "host-inside-sandbox").await;
    let ended = reach(&db, &session, "the bounded command finishes on the same host", || fact(&db, &session, "run.ended")).await;
    assert_eq!(ended["outcome"], "completed", "{ended}");
    let ended_rows = endings(&db, &session);
    assert_eq!(ended_rows.len(), 1, "{ended_rows:?}");
    assert_eq!(ended_rows[0]["call_id"], "inside");
    assert_eq!(ended_rows[0]["outcome"], "completed", "{ended_rows:?}");
    assert_eq!(fs::read_to_string(cwd.join("inside-marker")).unwrap(), "inside", "a bounded command runs in the sandbox on the refusing host");
    let inside_dispatched: i64 = db.query_row(
        "SELECT COUNT(*) FROM journal WHERE type='tool.dispatched' AND json_extract(content,'$.call_id')='inside'",
        [], |row| row.get(0)).unwrap();
    assert_eq!(inside_dispatched, 1, "the sandboxed command is really handed to the Device");
    let inside_approvals: i64 = db.query_row(
        "SELECT COUNT(*) FROM journal WHERE type='approval.started' AND session_id = ?1",
        [&session], |row| row.get(0)).unwrap();
    assert_eq!(inside_approvals, 0, "a bounded command inside the sandbox is trusted; it never asks");
    let _ = engine.stop().await;
}

/// Seed the journal row and its active projection as an earlier Engine wrote them.
fn seed_frozen(db: &Connection, session: &str, started: &Value, policy: &Value) {
    let block_id = started["block_id"].as_str().unwrap();
    let mut content = started.clone();
    let action = content["action"].as_object_mut().unwrap();
    let execution = action.remove("bash_execution").unwrap();
    let device = action["device_directories"]["host-ref"].as_object_mut().unwrap();
    let workspace = device.remove("workspace").unwrap();
    action.insert("resolved_paths".into(), json!({
        "device_id": execution["device_id"], "workspace": workspace, "cwd": execution["cwd"],
    }));
    content["action"]["device_directories"]["host-ref"]["policy"] = policy.clone();
    let action = &content["action"];
    let mut dispatch = json!({"name": action["name"], "title": action["title"],
        "arguments": action["arguments"], "resolved_paths": action["resolved_paths"]});
    dispatch.sort_all_objects();
    content.sort_all_objects();
    let digest = |text: &str| -> String { Sha256::digest(text.as_bytes()).iter()
        .take(8).map(|byte| format!("{byte:02x}")).collect() };
    let text = serde_json::to_string(&content).unwrap();
    let tx = db.unchecked_transaction().unwrap();
    let changed = tx.execute(
        "UPDATE journal SET content = ?1, content_digest = ?2 WHERE session_id = ?3 AND type = 'approval.started'
           AND json_extract(content, '$.block_id') = ?4",
        rusqlite::params![text, digest(&text), session, block_id],
    ).unwrap();
    assert_eq!(changed, 1, "exactly one parked approval is re-sealed");
    let changed = tx.execute(
        "UPDATE view_run_step SET content = ?1, content_digest = ?2
         WHERE session_id = ?3 AND agent_id = 'm' AND type = 'approval.started'
           AND source_key = 'block-start:' || ?4",
        rusqlite::params![text, digest(&text), session, block_id],
    ).unwrap();
    assert_eq!(changed, 1, "the frozen approval and its recovery projection agree");
    let tools: String = tx.query_row("SELECT open_tools FROM view_agent WHERE session_id = ?1 AND agent_id = 'm'",
        [session], |row| row.get(0)).unwrap();
    let mut tools: Value = serde_json::from_str(&tools).unwrap();
    let tool = tools.as_array_mut().unwrap().iter_mut()
        .find(|tool| tool["block"]["block"]["block_id"] == block_id).unwrap();
    tool["block"]["approved_fields_digest"] = json!(digest(&dispatch.to_string()));
    let changed = tx.execute("UPDATE view_agent SET open_tools = ?1 WHERE session_id = ?2 AND agent_id = 'm'",
        rusqlite::params![tools.to_string(), session]).unwrap();
    assert_eq!(changed, 1);
    tx.commit().unwrap();
}

// ---- fixture (the same shape as `bash_device_process.rs`, kept local to this file) ----

struct Model {
    endpoint: String,
    seen: Arc<Mutex<Vec<Value>>>,
    serving: JoinHandle<()>,
}

impl Model {
    async fn start(calls: Vec<(&'static str, Value)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let collected = seen.clone();
        let calls = Arc::new(calls);
        let serving = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let collected = collected.clone();
                let calls = calls.clone();
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let collected = collected.clone();
                    let calls = calls.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/v1/responses");
                        let body = request.into_body().collect().await?.to_bytes();
                        let mut requests = collected.lock().await;
                        requests.push(serde_json::from_slice(&body).unwrap());
                        let mut stream = String::new();
                        if requests.len() == 1 {
                            for (index, (id, arguments)) in calls.iter().enumerate() {
                                stream.push_str(&event("response.output_item.done", json!({"output_index":index,"item":{
                                    "type":"function_call","call_id":id,"name":"Bash","arguments":arguments.to_string()
                                }})));
                            }
                        } else {
                            stream.push_str(&event("response.output_text.delta", json!({"delta":"Fixture done"})));
                        }
                        stream.push_str(&event("response.completed", json!({"response":{"status":"completed"}})));
                        Ok::<_, hyper::Error>(Response::builder().header("content-type", "text/event-stream")
                            .body(Full::new(Bytes::from(stream))).unwrap())
                    }
                });
                let _ = http1::Builder::new().keep_alive(false)
                    .serve_connection(TokioIo::new(socket), service).await;
            }
        });
        Self { endpoint, seen, serving }
    }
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
}

impl Engine {
    async fn start(root: &Path, allow_unsandboxed: bool) -> Self {
        let path = root.join("engine.json");
        fs::write(&path, json!({
            "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"allow",
                "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
                "local_runtime":{"profile_dir":root.join("profile"),
                    "device_executable":fixture_device_binary::device_binary(),"scope":{
                    "operations":["file.stat","exec","process.status","process.log","process.wait","process.terminate"],
                    "read_roots":["/"],"write_roots":["/"],"deny_roots":[],"allow_unsandboxed":allow_unsandboxed}}},
            "components":{"store":{"type":"sqlite","config":{"path":"fixture.db"}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true}
        }).to_string()).unwrap();
        let executable = Path::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        let mut child = Command::new(executable).env_clear().current_dir(root)
            .args(["--config", path.to_str().unwrap(), "--parent-control"])
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
            .kill_on_drop(true).spawn().unwrap();
        let mut line = String::new();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        assert!(timeout(DEADLINE, output.read_line(&mut line)).await.unwrap().unwrap() > 0);
        let endpoint = line.trim_end().strip_prefix("Engine started: ").unwrap().to_owned();
        let client = Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(DEADLINE).build().unwrap();
        let token = Self::register(&client, &endpoint).await;
        Self { child, endpoint, client, token }
    }

    async fn register(client: &Client, endpoint: &str) -> String {
        let registration = client.post(format!("{endpoint}/v1/products"))
            .json(&json!({"product_id":PRODUCT,"name":"Bash escape fixture"}))
            .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
        let key = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(json!({"iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+120,
            "product_auth_version":"1","product_key_version":"1"}).to_string());
        let payload = format!("{header}.{claims}");
        let signed = SigningKey::<Sha256>::new(key).sign(payload.as_bytes()).to_bytes();
        format!("{payload}.{}", URL_SAFE_NO_PAD.encode(signed))
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let response = self.client.post(format!("{}{path}", self.endpoint)).bearer_auth(&self.token)
            .json(&body).send().await.unwrap();
        let status = response.status();
        let reply: Value = response.json().await.unwrap();
        assert!(status.is_success(), "{path}: {status} {reply:?}");
        reply
    }

    /// The session's permission: `{workspace}` is writable, `{workspace}/private-fixture` is denied
    /// for reading — both non-empty path rules — plus one tool rule that denies the escaped command.
    async fn run(&self, model: &Model, root: &Path, cwd: &Path, request: &str) -> String {
        let created = self.post("/sessions/create", json!({"main_agent_id":"m","request_id":format!("{request}-session")})).await;
        let session = created["session_id"].as_str().unwrap().to_owned();
        let request_id = format!("{request}-message");
        let receipt = self.post("/sessions/inputs/submit", json!({"session_id":session,
            "request_id":request_id,"input":{"kind":"message","text":"Run the fixture commands."},"config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model.endpoint,"max_retries":0}],
            "devices":{"list":[{"id":"host-ref","type":"local","root":root}]},
            "workspaces":{"active":"current","list":[{"id":"current","path":cwd,"device":"host-ref"}]},
            "permission":{"presence":"attended","attitude":"cautious","description":"escape fixture",
                "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":["{workspace}/private-fixture"]}},
                "rules":[{"tools":"Bash","agents":"*","match":{"command_contains":"deny-marker"},"decision":"deny",
                    "reason":"never the deny-marker command"}]}
        }})).await;
        assert_eq!(receipt, json!({"status":"accepted","request_id":request_id}));
        session
    }

    async fn stop(mut self) {
        self.child.stdin.as_mut().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(DEADLINE, self.child.wait()).await.unwrap().unwrap().success());
    }
}

/// Opened read-write: the one test that holds a pre-upgrade pending approval re-seals its parked row.
fn open_db(root: &Path) -> Connection {
    Connection::open(root.join("fixture.db")).unwrap()
}

fn endings(db: &Connection, session: &str) -> Vec<Value> {
    db.prepare("SELECT content FROM journal WHERE session_id = ?1 AND type = 'tool.ended' ORDER BY seq")
        .unwrap().query_map([session], |row| row.get::<_, String>(0)).unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap()).collect()
}

fn fact(db: &Connection, session: &str, kind: &str) -> Option<Value> {
    db.query_row("SELECT content FROM journal WHERE session_id = ?1 AND type = ?2 ORDER BY seq DESC LIMIT 1",
        rusqlite::params![session, kind], |row| row.get::<_, String>(0))
        .optional().unwrap().map(|raw| serde_json::from_str(&raw).unwrap())
}

async fn until<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(Instant::now() < deadline, "fixture did not reach expected state");
        // 10 ms: an in-process SQLite query (the tiering in AGENTS.md), not an HTTP round trip.
        sleep(Duration::from_millis(10)).await;
    }
}

/// `until`, for a wait whose failure should say *where* the Run stopped. A refusal that is relayed
/// and a refusal that parks the Run forever look the same from the outside — the command did not
/// run — so when the expected row never arrives the journal is printed: which step the Run reached,
/// and whether it is still waiting on something, is then part of the failure rather than a guess.
async fn reach<T>(db: &Connection, session: &str, what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = check() {
            return value;
        }
        if Instant::now() >= deadline {
            let rows: Vec<String> = db
                .prepare("SELECT type || ' ' || COALESCE(json_extract(content,'$.call_id'), '') || ' ' || COALESCE(json_extract(content,'$.outcome'), '') FROM journal WHERE session_id = ?1 ORDER BY seq")
                .unwrap()
                .query_map([session], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|row| row.unwrap())
                .collect();
            panic!("fixture did not reach expected state: {what}. journal so far: {rows:?}. tool.ended rows: {:?}", refusals(db, session));
        }
        sleep(Duration::from_millis(10)).await;
    }
}

/// Every `tool.ended` row of one session, in order, as `(call_id, outcome, deny_basis or null, content)`.
fn refusals(db: &Connection, session: &str) -> Vec<Value> {
    db.prepare("SELECT content FROM journal WHERE session_id = ?1 AND type = 'tool.ended' ORDER BY seq")
        .unwrap().query_map([session], |row| row.get::<_, String>(0)).unwrap()
        .map(|row| {
            let row: Value = serde_json::from_str(&row.unwrap()).unwrap();
            json!({"call_id": row["call_id"], "outcome": row["outcome"], "deny_basis": row.get("deny_basis"),
                "content": row["message"]["content"]})
        })
        .collect()
}
