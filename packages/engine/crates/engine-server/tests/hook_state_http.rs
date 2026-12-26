//! A synchronous hook's cross-round state through a real Engine, a real Local
//! Device and real HTTP hooks (HK-15).
//!
//! @scenario hook-cross-round-state@732162ebab24977f
//! @proves HK-02 HK-08 HK-15 HK-10 V-19 C-09

mod pre_compact_support;
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    fs,
    net::Ipv4Addr,
    path::Path,
    process::Stdio,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePrivateKey, DecodePublicKey},
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::Mutex,
    time::timeout,
};
use zeroize::Zeroizing;

use pre_compact_support::{receive, reply, seal};

const WAIT: Duration = Duration::from_secs(30);
const PRODUCT: &str = "hook-state-fixture";
const AGENT: &str = "m";
const BEARER: &str = "synthetic-hook-state-bearer";
/// `(key, value)` of one committed tool-state key.
type StateRow = (String, Value);

// ── Engine ────────────────────────────────────────────────────────────────

struct Engine {
    child: Child,
    origin: String,
    http: Client,
    token: Zeroizing<String>,
    transport: RsaPublicKey,
    database: Connection,
}

impl Engine {
    /// Start a node on the database in `root`, under the given master key.
    /// A successor on the same database must pass the key the crashed node
    /// used: the configuration's sealed secrets are wrapped under it.
    async fn start_with_master(root: &Path, master: &Zeroizing<String>) -> Self {
        let config = root.join("engine.json");
        let database = root.join("engine.db");
        fs::write(&config, json!({
            "server": {
                "deployment_mode":"single", "host":"127.0.0.1", "port":0, "local_devices":"allow",
                "transport_key": fixture_transport_key::TRANSPORT_KEY_PEM,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${STATE_FIXTURE_MASTER}"}]},
                "local_runtime":{"profile_dir":root.join("runtime-profile"),
                    "device_executable":fixture_device_binary::device_binary(),"scope":{
                    "operations":["file.stat","file.read","file.write"],
                    "read_roots":[root],"write_roots":[root],"deny_roots":[],"allow_unsandboxed":true}},
            },
            "components": {"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth": {"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        if cfg!(windows) {
            command.env("TEMP", root).env("TMP", root).env("USERPROFILE", root);
        }
        let mut child = command
            .env("STATE_FIXTURE_MASTER", master.as_str())
            .env("TOKIO_WORKER_THREADS", "2")
            .current_dir(root)
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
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
            .json(&json!({"product_id": PRODUCT, "name":"Hook state fixture"}))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let transport = RsaPublicKey::from_public_key_pem(registration["transport_public_key_pem"].as_str().unwrap()).unwrap();
        let database = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self { child, origin, http, token: jwt(private), transport, database }
    }

    async fn start(root: &Path) -> Self {
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        Self::start_with_master(root, &master).await
    }

    async fn post(&self, path: &str, payload: Value) -> (StatusCode, Value) {
        let response = self.http.post(format!("{}{path}", self.origin))
            .bearer_auth(self.token.as_str()).json(&payload).send().await.unwrap();
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        (status, body)
    }

    async fn send(&self, session: &str, request: &str, config: &Value) {
        let (status, body) = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":request,
            "input":{"kind":"message","text":"fixture request"},"config":config,
        })).await;
        assert_eq!(status, StatusCode::OK, "submit input: {:?}", body["error"]);
        assert_eq!(body, json!({"status":"accepted","request_id":request}));
    }

    async fn approve(&self, session: &str, block: &str) {
        let (status, receipt) = self.post("/sessions/blocks/respond", json!({
            "session_id": session, "block_id": block,
            "response": {"kind": "approval", "decision": "approved"},
        })).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(receipt, json!({"status": "recorded", "block_id": block}));
    }

    /// Every journal row of the agent, in order.
    fn journal(&self, session: &str) -> Vec<Row> {
        self.database.prepare_cached(
            "SELECT type, content, seq, run_id, step, occurred_at FROM journal
             WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
        ).unwrap().query_map(params![session, AGENT], |row| {
            Ok(Row {
                kind: row.get(0)?,
                content: serde_json::from_str(&row.get::<_, String>(1)?).unwrap(),
                seq: row.get(2)?,
                run_id: row.get(3)?,
                step: row.get(4)?,
                occurred_at: row.get(5)?,
            })
        }).unwrap().map(|row| row.unwrap()).collect()
    }

    /// `(source_key, kind)` of the agent's hook run-source identities, in Journal order.
    fn hook_identities(&self, session: &str) -> Vec<(String, String)> {
        self.database.prepare_cached(
            "SELECT source_key, kind FROM run_source_identity
             WHERE session_id = ?1 AND agent_id = ?2 AND source_key LIKE 'hook:%' ORDER BY seq",
        ).unwrap().query_map(params![session, AGENT], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap().map(|row| row.unwrap()).collect()
    }

    /// The agent's committed synchronous hook states, by handler id.
    fn hook_states(&self, session: &str) -> Vec<StateRow> {
        self.database.prepare_cached(
            "SELECT key, value FROM view_tool_state
             WHERE session_id = ?1 AND agent_id = ?2 AND key LIKE 'hook:%' ORDER BY key",
        ).unwrap().query_map(params![session, AGENT], |row| {
            Ok((row.get(0)?, serde_json::from_str(&row.get::<_, String>(1)?).unwrap()))
        }).unwrap().map(|row| row.unwrap()).collect()
    }

    /// Wait until no lease is held and the run has ended.
    async fn wait_ended(&self, session: &str) -> Vec<Row> {
        timeout(WAIT, async {
            loop {
                let leased = self.database.query_row(
                    "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = ?2)",
                    params![session, AGENT], |row| row.get::<_, bool>(0),
                ).unwrap();
                let rows = self.journal(session);
                if !leased && rows.iter().any(|row| row.kind == "run.ended") {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("fixture run did not settle"))
    }

    /// Wait until the agent's journal has `count` rows of `kind`, then return it all.
    async fn wait_for_count(&self, session: &str, kind: &str, count: usize) -> Vec<Row> {
        timeout(WAIT, async {
            loop {
                let rows = self.journal(session);
                if rows.iter().filter(|row| row.kind == kind).count() >= count {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("fixture did not persist {count} × {kind}"))
    }

    async fn stop(mut self) {
        self.child.stdin.as_mut().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(self.child.wait().await.unwrap().success());
    }

    /// Kill the process the way a crash does: no shutdown frame, no exit
    /// path, whatever was in flight is abandoned where it was.
    async fn crash(mut self) {
        self.child.kill().await.expect("kill the Engine");
        self.child.try_wait().unwrap();
    }
}

struct Row {
    kind: String,
    content: Value,
    seq: i64,
    run_id: Option<String>,
    step: Option<i64>,
    occurred_at: f64,
}

fn rows<'a>(journal: &'a [Row], kind: &str) -> Vec<&'a Row> {
    journal.iter().filter(|row| row.kind == kind).collect()
}

fn one<'a>(journal: &'a [Row], kind: &str) -> &'a Row {
    let found = rows(journal, kind);
    assert_eq!(found.len(), 1, "expected exactly one {kind}: {:?}", found.iter().map(|r| &r.content).collect::<Vec<_>>());
    found[0]
}

fn jwt(private: RsaPrivateKey) -> Zeroizing<String> {
    let now = UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss":PRODUCT,"aud":"anywhere-engine","iat":now,"exp":now+300,
        "product_auth_version":"1","product_key_version":"1",
    }).to_string());
    let input = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(private).sign(input.as_bytes());
    Zeroizing::new(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes())))
}

// ── Scripted model ─────────────────────────────────────────────────────────

/// Answers every `/v1/responses` from the scripted turns. A turn is a list of
/// tool calls; an empty list ends the run with plain text.
type Turns = Vec<Vec<(&'static str, Value)>>;

struct Model {
    origin: String,
}

impl Model {
    async fn start(script: Turns) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let origin = format!("http://{}/v1", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new((script, 0usize)));
        // Drive the listener from a spawned task: a lazy accept loop awaited
        // after a listener would deadlock against the Engine's first request.
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let state = state.clone();
                tokio::spawn(async move { serve(socket, state).await });
            }
        });
        Self { origin }
    }
}

async fn serve(mut socket: TcpStream, state: Arc<Mutex<(Turns, usize)>>) {
    use tokio::io::AsyncReadExt as _;
    let mut reader = BufReader::new(&mut socket);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" { break; }
        if let Some((_, value)) = line.split_once(':') {
            if line.starts_with("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    let mut body = vec![0; length.unwrap()];
    reader.read_exact(&mut body).await.unwrap();
    let (calls, round) = {
        let mut state = state.lock().await;
        let round = state.1;
        state.1 += 1;
        (state.0.get(round).cloned().unwrap_or_default(), round)
    };
    let mut events = String::new();
    for (index, (name, arguments)) in calls.iter().enumerate() {
        events.push_str(&format!("event: response.output_item.done\ndata: {}\n\n", json!({
            "type":"response.output_item.done","output_index":index,
            "item":{"type":"function_call","call_id":format!("call-{round}-{index}"),
                    "name":name,"arguments":arguments.to_string()}})));
    }
    if calls.is_empty() {
        events.push_str(&format!("event: response.output_text.delta\ndata: {}\n\n",
            json!({"type":"response.output_text.delta","delta":"Fixture finished"})));
    }
    events.push_str("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n");
    reply(socket, "200 OK", "Content-Type: text/event-stream\r\n", &events).await;
}

// ── Hook server ───────────────────────────────────────────────────────────

/// A real HTTP hook on a loopback listener. Each test accepts one request at a
/// time, so the Engine's call and the test's reply are strictly ordered and no
/// reply can be written before the request that asked for it.
struct Hook {
    listener: TcpListener,
    endpoint: String,
}

impl Hook {
    async fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        Self { listener, endpoint }
    }

    /// Accept the next callback without answering it yet.
    async fn accept(&self) -> (TcpStream, Value) {
        let (stream, _, _, body) = receive(&self.listener).await;
        (stream, body)
    }

    /// Accept the next callback and answer it with `status` / `body`.
    async fn answer(&self, status: &'static str, body: &str) -> Value {
        let (stream, body_in) = self.accept().await;
        reply(stream, status, "Content-Type: application/json\r\n", body).await;
        body_in
    }
}

/// A synchronous handler with cross-round state. `reads` is the field list the
/// handler reads back under its own id; `writes` the fields it may write.
fn handler(engine: &Engine, hook: &Hook, event: &str, id: &str, path: &str, on_failure: &str,
    reads: Option<Value>, writes: Option<Value>) -> Value {
    let mut handler = json!({
        "id":id, "event":event, "mode":"sync", "url":format!("{}{path}", hook.endpoint),
        "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},
        "timeout_s":5.0, "on_failure":on_failure,
    });
    if let Some(reads) = reads { handler["state_reads"] = reads; }
    if let Some(writes) = writes { handler["state_writes"] = writes; }
    handler
}

/// The request configuration for one session, for the workspace at `workspace`.
/// `allow` is the write scope; a target outside it is an "unsure" write (PM-22)
/// the disposition table asks about (PM-24), which is where the `approval`
/// timing is consulted.
fn config(model: &Model, workspace: &Path, hooks: Value) -> Value {
    json!({
        "agent":{"name":AGENT,"model_policy":{"model_id":"fixture-model"},"tools":["Write"]},
        "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                   "max_retries":0,"base_url":model.origin}],
        "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"workspace-device","path":workspace}]},
        "permission":{"presence":"attended","attitude":"cautious","description":"hook state fixture",
            "paths":{"write":{"allow":[format!("{}/allowed", workspace.display())]}}},
        "hooks": hooks,
    })
}

async fn session(engine: &Engine, request: &str) -> String {
    let (status, created) = engine.post("/sessions/create", json!({"request_id":request,"main_agent_id":AGENT})).await;
    assert_eq!(status, StatusCode::OK, "create session: {:?}", created["error"]);
    created["session_id"].as_str().unwrap().to_owned()
}

/// A `Write` call of `content` to `path`, relative to the workspace.
fn write(path: &str, content: &str) -> Vec<(&'static str, Value)> {
    vec![("Write", json!({"path":path,"content":content}))]
}

/// The `step_boundary` handler of the scenario: it reads and writes the two
/// fields of its own state.
fn tracker(engine: &Engine, hook: &Hook, on_failure: &str) -> Value {
    handler(engine, hook, "step_boundary", "tracker", "/boundary", on_failure,
        Some(json!({"tracker": ["project_revision", "seen_notes"]})),
        Some(json!(["project_revision", "seen_notes"])))
}

/// The state a handler's request carries back, or `None` when the request
/// omits `state` altogether (HK-02: no matching committed field).
fn carried(request: &Value) -> Option<&Value> {
    request.get("state")
}

// ── hook-cross-round-state ─────────────────────────────────────────────────

// Q-0072 as reported: the first callback answers `pass` with a state, and the
// second request of the same agent must carry it back. The state commits with
// the inputs of the read point that adopted it, and the next Run's
// execution-start callback reads it from the committed view.
// @proves HK-15 HK-02 V-19
#[tokio::test]
async fn a_pass_with_state_is_committed_and_the_next_run_reads_it_back() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        // Run 1: one text-only step. Run 2: one text-only step.
        let model = Model::start(vec![vec![], vec![]]).await;
        let s = session(&engine, "q-0072").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "fail")]));
        engine.send(&s, "r1", &cfg).await;

        // Run 1, the execution-start read point. No `state`: nothing is committed.
        let first = hook.answer("200 OK",
            r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#).await;
        assert_eq!(first["event"], "step_boundary");
        assert_eq!(first["payload"]["phase"], "initial");
        assert_eq!(first["payload"]["pending_inputs"][0]["request_id"], "r1");
        assert!(carried(&first).is_none(), "the first request carries no state: nothing is committed yet");
        let event_id = first["event_id"].as_str().filter(|id| !id.is_empty()).unwrap().to_owned();
        // The same read point asks once per handler. Run 1's step boundary:
        // before the model, no pending input.
        let before_model = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(before_model["payload"]["phase"], "before_step");
        assert_eq!(carried(&before_model), Some(&json!({"tracker": {"project_revision":"rev-12","seen_notes":1}})),
            "the very next callback of the same Run already reads the committed state");
        let journal = engine.wait_ended(&s).await;
        let applied = one(&journal, "hook.applied");
        assert_eq!(applied.content, json!({
            "hook_id":"tracker", "hook_event":"step_boundary", "event_id":event_id,
            "action":"pass", "boundary_id":applied.content["boundary_id"],
            "state":{"project_revision":"rev-12","seen_notes":1},
        }));
        let run1 = applied.run_id.clone().unwrap();
        assert_eq!(applied.step, Some(0));
        assert_eq!(engine.hook_states(&s), vec![
            ("hook:tracker".into(), json!({"project_revision":"rev-12","seen_notes":1}))
        ]);
        assert_eq!(engine.hook_identities(&s), vec![
            (format!("hook:tracker:{run1}:exec_start:applied"), "hook.applied".to_owned()),
        ], "the state row registers exactly one run-source identity (V-26)");

        // Run 2, a new execution: its execution-start callback carries the state.
        engine.send(&s, "r2", &cfg).await;
        let second = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(second["payload"]["phase"], "initial");
        assert_eq!(carried(&second), Some(&json!({"tracker": {"project_revision":"rev-12","seen_notes":1}})),
            "Q-0072: the second Run's request carries the state the first committed");
        // A `pass` without a state update writes no row (HK-10).
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        let journal = engine.wait_ended(&s).await;
        let after: Vec<&Row> = rows(&journal, "hook.applied").into_iter().filter(|row| row.seq > applied.seq).collect();
        assert!(after.is_empty(), "a pass without a state update is no row");
        assert_eq!(engine.hook_states(&s), vec![
            ("hook:tracker".into(), json!({"project_revision":"rev-12","seen_notes":1}))
        ], "the committed state stands across Runs");
        engine.stop().await;
    }).await.unwrap();
}

// The adopted `inject` and its state update are one transaction: the notice in
// the inbox, the state row in the Journal after it, each with its own identity.
// The next request reads the new state, and the model sees the notice.
// @proves HK-15 HK-10 IB-04
#[tokio::test]
async fn an_inject_with_state_commits_with_its_notice_and_the_next_request_reads_it() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        // Run 1: a tool call, so the Run has a second read point. Run 2: text.
        let model = Model::start(vec![write("allowed/note.txt", "v12"), vec![], vec![]]).await;
        let s = session(&engine, "inject-state").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "fail")]));
        engine.send(&s, "r1", &cfg).await;
        // Execution start: the handler compares the project version it remembers
        // and finds the project moved on.
        let first = hook.answer("200 OK",
            r#"{"action":"inject","title":"项目提示","text":"项目已更新到 rev-13。","state":{"project_revision":"rev-13","seen_notes":2}}"#).await;
        assert!(carried(&first).is_none());
        let event_id = first["event_id"].as_str().filter(|id| !id.is_empty()).unwrap().to_owned();
        // Before step 1 (the tool step): the handler has nothing to add.
        let before_step = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(before_step["payload"]["phase"], "before_step");
        assert_eq!(carried(&before_step), Some(&json!({"tracker": {"project_revision":"rev-13","seen_notes":2}})));
        // Before step 2: after the tool result, still nothing to add.
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        let journal = engine.wait_ended(&s).await;
        let applied = one(&journal, "hook.applied");
        assert_eq!(applied.content["action"], "inject");
        assert_eq!(applied.content["title"], "项目提示");
        assert_eq!(applied.content["text"], "项目已更新到 rev-13。");
        assert_eq!(applied.content["event_id"], event_id);
        assert_eq!(applied.content["state"], json!({"project_revision":"rev-13","seen_notes":2}));
        let run = applied.run_id.clone().unwrap();
        // The injected notice is the `input.received` row the hook's own source
        // key names; the user's message and the environment notice are others.
        let notices: Vec<&Row> = rows(&journal, "input.received").into_iter()
            .filter(|row| row.content["hook_run_id"] == json!(run)).collect();
        assert_eq!(notices.len(), 1, "one injected notice");
        let notice = notices[0];
        assert_eq!(notice.content["kind"], "system_notice");
        assert_eq!(notice.content["request_id"], format!("hook:tracker:{run}:exec_start"));
        assert_eq!(notice.content["messages"][0]["content"], "项目已更新到 rev-13。");
        // The user's message was read before the injection.
        let user_message = rows(&journal, "input.received").into_iter()
            .find(|row| row.content["request_id"] == json!("r1")).unwrap();
        assert!(user_message.seq < notice.seq, "the injection follows the input it rode in with");
        // One transaction: the notice and the state row share the clock sample
        // and the Run start precedes both.
        assert_eq!(notice.occurred_at, applied.occurred_at, "one clock sample for the whole batch");
        assert_eq!(applied.seq, notice.seq + 1, "the state row follows its injection");
        assert_eq!(engine.hook_identities(&s), vec![
            (format!("hook:tracker:{run}:exec_start"), "input.received".to_owned()),
            (format!("hook:tracker:{run}:exec_start:applied"), "hook.applied".to_owned()),
        ], "the notice and the state row each register once, the notice first");
        assert_eq!(engine.hook_states(&s), vec![
            ("hook:tracker".into(), json!({"project_revision":"rev-13","seen_notes":2}))
        ]);
        assert_eq!(fs::read_to_string(workspace.join("allowed/note.txt")).unwrap(), "v12");
        engine.stop().await;
    }).await.unwrap();
}

// A state update outside `state_writes` is an invalid answer. The handler
// declared `pass`, so this read point injects nothing and the committed state
// stands; the undeclared key lands nowhere.
// @proves HK-15 HK-06
#[tokio::test]
async fn an_out_of_scope_state_update_keeps_the_committed_state() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let model = Model::start(vec![vec![], vec![], vec![]]).await;
        let s = session(&engine, "rogue-state").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "pass")]));
        engine.send(&s, "r1", &cfg).await;
        hook.answer("200 OK", r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#).await;
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        engine.wait_ended(&s).await;
        assert_eq!(engine.hook_states(&s), vec![
            ("hook:tracker".into(), json!({"project_revision":"rev-12","seen_notes":1}))
        ]);
        // A later Run answers with a key it never declared.
        engine.send(&s, "r2", &cfg).await;
        let request = hook.answer("200 OK",
            r#"{"action":"inject","title":"rogue","text":"must not land","state":{"project_revision":"rev-13","rogue":true}}"#).await;
        assert_eq!(carried(&request), Some(&json!({"tracker": {"project_revision":"rev-12","seen_notes":1}})));
        // The invalid answer is the handler's `on_failure` (`pass`): no inject,
        // no state change, and the Run goes on.
        let journal = engine.wait_ended(&s).await;
        let after: Vec<&Row> = rows(&journal, "hook.applied").into_iter()
            .filter(|row| row.content["state"]["rogue"] == json!(true)).collect();
        assert!(after.is_empty(), "an out-of-scope answer writes no state row");
        assert!(!journal.iter().any(|row| row.kind == "input.received" && row.content["title"] == "rogue"),
            "the invalid inject did not reach the inbox");
        assert_eq!(engine.hook_states(&s), vec![
            ("hook:tracker".into(), json!({"project_revision":"rev-12","seen_notes":1}))
        ], "the committed state stands");
        let leaked: i64 = engine.database.query_row(
            "SELECT count(*) FROM view_tool_state WHERE value LIKE '%rogue%'",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(leaked, 0, "the undeclared key lands nowhere");
        engine.stop().await;
    }).await.unwrap();
}

// `state: null` clears the handler's whole state. The clearing row is still
// committed, and the next request omits `state` altogether (HK-02).
// @proves HK-15 HK-02
#[tokio::test]
async fn a_null_state_clears_the_handler_and_the_next_request_omits_state() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let model = Model::start(vec![vec![], vec![], vec![]]).await;
        let s = session(&engine, "null-clear").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "fail")]));
        engine.send(&s, "r1", &cfg).await;
        hook.answer("200 OK", r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#).await;
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        engine.wait_ended(&s).await;
        assert_eq!(engine.hook_states(&s).len(), 1);
        // A later Run clears it.
        engine.send(&s, "r2", &cfg).await;
        let request = hook.answer("200 OK", r#"{"action":"pass","state":null}"#).await;
        assert_eq!(carried(&request), Some(&json!({"tracker": {"project_revision":"rev-12","seen_notes":1}})));
        // The next read point of the same Run: no `state` at all.
        let cleared = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert!(carried(&cleared).is_none(), "a cleared handler's request omits `state` (HK-02)");
        let journal = engine.wait_ended(&s).await;
        let applied = rows(&journal, "hook.applied");
        assert_eq!(applied.len(), 2);
        assert_eq!(applied[1].content["state"], Value::Null, "the clearing row is committed");
        assert!(engine.hook_states(&s).is_empty(), "the key left the view");
        // And a third Run still omits it.
        engine.send(&s, "r3", &cfg).await;
        let third = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert!(carried(&third).is_none());
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        engine.wait_ended(&s).await;
        engine.stop().await;
    }).await.unwrap();
}

// The `approval` timing carries state the same way. `allow` releases the call
// and keeps its state; `deny` refuses it and keeps its state; `pass` leaves the
// decision to the disposition table and keeps its state. Every adopted answer
// is one `hook.applied` row, and the next request reads the state back.
// @proves HK-15 HK-05 HK-08
#[tokio::test]
async fn approval_answers_carry_their_state_whatever_the_decision() {
    timeout(WAIT * 4, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let approver = |engine: &Engine, hook: &Hook| handler(engine, hook, "approval", "approver", "/approval", "deny",
            Some(json!({"approver": ["decisions", "last"]})), Some(json!(["decisions", "last"])));

        // ── allow: released, no approval card, the state commits with it.
        let model = Model::start(vec![write("out.txt", "released"), vec![]]).await;
        let s = session(&engine, "approval-allow-state").await;
        let cfg = config(&model, &workspace, json!([approver(&engine, &hook)]));
        engine.send(&s, "r1", &cfg).await;
        let ask = hook.answer("200 OK", r#"{"action":"allow","state":{"decisions":1,"last":"allow"}}"#).await;
        assert_eq!(ask["event"], "approval");
        assert!(carried(&ask).is_none());
        let journal = engine.wait_ended(&s).await;
        let applied = one(&journal, "hook.applied");
        assert_eq!(applied.content["hook_event"], "approval");
        assert_eq!(applied.content["action"], "allow");
        assert_eq!(applied.content["state"], json!({"decisions":1,"last":"allow"}));
        let allow_seq = applied.seq;
        assert!(rows(&journal, "approval.started").is_empty(), "a released call opens no approval");
        let dispatched = one(&journal, "tool.dispatched");
        assert!(dispatched.seq > allow_seq, "the adopted answer precedes the dispatch it released");
        assert_eq!(dispatched.content["allow_basis"]["hooks"][0]["decision"], "allow");
        assert_eq!(engine.hook_states(&s), vec![
            ("hook:approver".into(), json!({"decisions":1,"last":"allow"}))
        ]);

        // ── deny: refused, the state commits with the refusal.
        let model = Model::start(vec![write("out2.txt", "refused"), vec![]]).await;
        let s2 = session(&engine, "approval-deny-state").await;
        let cfg2 = config(&model, &workspace, json!([approver(&engine, &hook)]));
        engine.send(&s2, "d1", &cfg2).await;
        hook.answer("200 OK", r#"{"action":"deny","reason":"not allowed","state":{"decisions":2,"last":"deny"}}"#).await;
        let journal = engine.wait_ended(&s2).await;
        let applied = one(&journal, "hook.applied");
        assert_eq!(applied.content["action"], "deny");
        assert_eq!(applied.content["state"], json!({"decisions":2,"last":"deny"}));
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied");
        assert!(rows(&journal, "approval.started").is_empty());
        assert_eq!(engine.hook_states(&s2), vec![
            ("hook:approver".into(), json!({"decisions":2,"last":"deny"}))
        ]);

        // ── pass: the disposition table asks a human, and the state commits.
        let model = Model::start(vec![write("out3.txt", "asked"), vec![], vec![]]).await;
        let s3 = session(&engine, "approval-pass-state").await;
        let cfg3 = config(&model, &workspace, json!([approver(&engine, &hook)]));
        engine.send(&s3, "p1", &cfg3).await;
        hook.answer("200 OK", r#"{"action":"pass","state":{"decisions":3,"last":"pass"}}"#).await;
        let journal = engine.wait_for_count(&s3, "hook.applied", 1).await;
        let applied = one(&journal, "hook.applied");
        assert_eq!(applied.content["action"], "pass");
        assert_eq!(applied.content["hook_event"], "approval");
        assert_eq!(applied.content["state"], json!({"decisions":3,"last":"pass"}));
        let started = one(&journal, "approval.started");
        assert_eq!(started.content["reason"]["hooks"][0]["decision"], "pass", "HK-08: whoever was asked is on record");
        assert_eq!(engine.hook_states(&s3), vec![
            ("hook:approver".into(), json!({"decisions":3,"last":"pass"}))
        ]);
        engine.approve(&s3, started.content["block_id"].as_str().unwrap()).await;
        engine.wait_ended(&s3).await;
        assert_eq!(fs::read_to_string(workspace.join("out3.txt")).unwrap(), "asked");
        assert_eq!(engine.hook_states(&s3).len(), 1, "the human's answer changes no hook state");

        // ── The next call of the same agent reads the state back.
        let model = Model::start(vec![write("out4.txt", "again"), vec![]]).await;
        let cfg4 = config(&model, &workspace, json!([approver(&engine, &hook)]));
        engine.send(&s3, "p2", &cfg4).await;
        let again = hook.answer("200 OK", r#"{"action":"allow"}"#).await;
        assert_eq!(carried(&again), Some(&json!({"approver": {"decisions":3,"last":"pass"}})),
            "the next approval request carries the committed state");
        let journal = engine.wait_ended(&s3).await;
        assert_eq!(rows(&journal, "hook.applied").len(), 1, "an allow without a state update is no state row");
        assert_eq!(engine.hook_states(&s3), vec![
            ("hook:approver".into(), json!({"decisions":3,"last":"pass"}))
        ], "the committed state stands");
        engine.stop().await;
    }).await.unwrap();
}

// A `pre_tool` rewrite that also carries a state update: the adopted rewrite is
// one `hook.applied` row that carries both (HK-04), and the next call's
// `pre_tool` request reads the state back. A same-named tool's own state is a
// different key and never mixes with the handler's.
// @proves HK-15 HK-04
#[tokio::test]
async fn a_pre_tool_rewrite_carries_its_state_and_the_next_call_reads_it() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let guard = handler(&engine, &hook, "pre_tool", "guard", "/pre", "deny",
            Some(json!({"guard": ["rewrites"]})), Some(json!(["rewrites"])));
        // Two tool calls, then text.
        let model = Model::start(vec![write("allowed/a.txt", "one"), write("allowed/b.txt", "two"), vec![]]).await;
        let s = session(&engine, "rewrite-state").await;
        let cfg = config(&model, &workspace, json!([guard]));
        engine.send(&s, "r1", &cfg).await;
        let first = hook.answer("200 OK",
            r#"{"action":"rewrite","arguments":{"path":"allowed/a.txt","content":"rewritten"},"state":{"rewrites":1}}"#).await;
        assert_eq!(first["event"], "pre_tool");
        assert!(carried(&first).is_none());
        // The rewritten call runs; the model's second call is asked next, and
        // its request carries the state the rewrite committed. The third turn
        // is text, so no third call is asked.
        let second = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(carried(&second), Some(&json!({"guard": {"rewrites":1}})), "the next pre_tool request reads the state");
        let journal = engine.wait_ended(&s).await;
        let applied = one(&journal, "hook.applied");
        assert_eq!(applied.content["hook_event"], "pre_tool");
        assert_eq!(applied.content["action"], "rewrite");
        assert_eq!(applied.content["arguments"], json!({"path":"allowed/a.txt","content":"rewritten"}));
        assert_eq!(applied.content["state"], json!({"rewrites":1}), "HK-04: the rewrite row carries the state");
        assert_eq!(fs::read_to_string(workspace.join("allowed/a.txt")).unwrap(), "rewritten");
        assert_eq!(engine.hook_states(&s), vec![("hook:guard".into(), json!({"rewrites":1}))]);
        engine.stop().await;
    }).await.unwrap();
}

// A configuration update that removes the handler leaves its committed state
// where it is. The next Run is not asked, the key keeps its value, and nothing
// of the handler runs again.
// @proves HK-15 CF-02
#[tokio::test]
async fn removing_the_handler_keeps_its_committed_state_in_place() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let model = Model::start(vec![vec![], vec![]]).await;
        let s = session(&engine, "removed-handler").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "fail")]));
        engine.send(&s, "r1", &cfg).await;
        hook.answer("200 OK", r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#).await;
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        engine.wait_ended(&s).await;
        let before = engine.hook_states(&s);
        assert_eq!(before, vec![("hook:tracker".into(), json!({"project_revision":"rev-12","seen_notes":1}))]);
        let calls_before = rows(&engine.journal(&s), "hook.applied").len();

        // The product removes the handler and starts another Run.
        let mut without = cfg.clone();
        without["hooks"] = json!([]);
        engine.send(&s, "r2", &without).await;
        // The removed handler is not asked for this Run. Wait for the second
        // Run to end, then confirm nothing reached the hook server meanwhile.
        let journal = engine.wait_for_count(&s, "run.ended", 2).await;
        engine.wait_ended(&s).await;
        assert!(tokio::time::timeout(Duration::from_millis(500), hook.listener.accept()).await.is_err(),
            "a removed handler is not asked again");
        assert_eq!(rows(&journal, "run.ended").len(), 2);
        assert_eq!(rows(&journal, "hook.applied").len(), calls_before, "no state row for a handler that did not run");
        assert_eq!(engine.hook_states(&s), before,
            "the handler's committed state stays in place after it left the configuration");

        // Re-declaring the handler under the same id reads the old state back:
        // the state belongs to the agent and the handler id, not to one
        // configuration.
        engine.send(&s, "r3", &cfg).await;
        let again = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(carried(&again), Some(&json!({"tracker": {"project_revision":"rev-12","seen_notes":1}})),
            "a re-declared handler reads back the state the agent committed");
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        engine.wait_ended(&s).await;
        assert_eq!(engine.hook_states(&s), before);
        engine.stop().await;
    }).await.unwrap();
}

// ── crash and takeover ────────────────────────────────────────────────────

/// The durable invariants of one adopted answer, however many nodes it took
/// to commit it: exactly one state row, exactly one run-source identity for
/// it, the committed state it carried, and no state row of any other content.
fn assert_one_answer(engine: &Engine, session: &str, run: &str, state: &Value) {
    let journal = engine.journal(session);
    let applied: Vec<&Row> = rows(&journal, "hook.applied").into_iter()
        .filter(|row| row.run_id.as_deref() == Some(run)).collect();
    assert_eq!(applied.len(), 1, "exactly one `hook.applied` for the answer: {:?}",
        applied.iter().map(|row| &row.content).collect::<Vec<_>>());
    assert_eq!(applied[0].content["state"], *state);
    let key = format!("hook:tracker:{run}:exec_start:applied");
    assert_eq!(engine.hook_identities(session), vec![(key, "hook.applied".to_owned())],
        "one run-source identity for the answer, whichever node committed it");
    assert_eq!(engine.hook_states(session), vec![("hook:tracker".into(), state.clone())],
        "the committed state is the one the answer carried");
}

// The node dies before the handler's answer is committed. Nothing of the
// answer is durable: no state row, no identity, the state it would have
// replaced still standing. The successor calls the handler again for the same
// logical event (HK-07); the product recognizes the event and answers the
// same; the answer commits once, and the Run goes on.
// @proves HK-15 HK-07 C-09
#[tokio::test]
async fn a_crash_before_the_answer_commits_is_reasked_and_commits_once() {
    timeout(WAIT * 3, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        // Two Engines on one database: the node that crashes and its successor.
        let model = Model::start(vec![vec![]]).await;
        let hook = Hook::start().await;
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let engine = Engine::start_with_master(&root, &master).await;
        let s = session(&engine, "crash-reask").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "fail")]));
        // Both nodes read one hook endpoint, so the successor's callback for
        // the same event reaches this test too.
        engine.send(&s, "r1", &cfg).await;
        // The handler is asked, and the node dies before any answer is written.
        let (stream, asked) = hook.accept().await;
        assert_eq!(asked["payload"]["phase"], "initial");
        assert!(carried(&asked).is_none());
        let event = asked["event_id"].as_str().filter(|id| !id.is_empty()).unwrap().to_owned();
        drop(stream);
        engine.crash().await;
        {
            // Nothing of the answer is durable. The database is read on a
            // fresh connection because the crashed node's pages are gone.
            let db = Connection::open_with_flags(root.join("engine.db"), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            db.busy_timeout(Duration::from_secs(1)).unwrap();
            let applied: i64 = db.query_row("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'hook.applied'",
                params![s], |row| row.get(0)).unwrap();
            assert_eq!(applied, 0, "a crash before the commit writes no state row");
            let started: i64 = db.query_row("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.started'",
                params![s], |row| row.get(0)).unwrap();
            // The execution-start batch is one transaction with the state row:
            // it is either wholly committed or not at all. Here the handler
            // had not answered, so nothing committed.
            assert_eq!(started, 0, "the Run start, its input and the state row commit together");
            let inbox: i64 = db.query_row("SELECT count(*) FROM inbox WHERE session_id = ?1", params![s], |row| row.get(0)).unwrap();
            assert_eq!(inbox, 1, "the message that woke the Run is still queued");
            let status: String = db.query_row("SELECT status FROM view_agent WHERE session_id = ?1", params![s], |row| row.get(0)).unwrap();
            assert_eq!(status, "idle", "a Run that never started leaves the agent idle");
            let lease: i64 = db.query_row("SELECT count(*) FROM lease WHERE session_id = ?1", params![s], |row| row.get(0)).unwrap();
            assert_eq!(lease, 1, "the dead node's credential outlives it until the successor revokes it");
        }

        // The successor node. Startup recovery revokes the dead node's
        // credential; the patrol claims the agent and prepares the boundary
        // again, so the handler is asked for the same event.
        let successor = Engine::start_with_master(&root, &master).await;
        let (stream, reasked) = tokio::time::timeout(WAIT, hook.accept()).await
            .expect("the successor asks the handler again");
        assert_eq!(reasked["event"], "step_boundary");
        assert_eq!(reasked["payload"]["phase"], "initial");
        assert_eq!(reasked["event_id"], event, "HK-07: the same logical event, so the product can recognize it");
        // The product answers the same content it would have before the crash.
        reply(stream, "200 OK", "Content-Type: application/json\r\n",
            r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#).await;
        // The successor's own boundary before the model.
        let before = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(before["payload"]["phase"], "before_step");
        let journal = successor.wait_ended(&s).await;
        assert_eq!(rows(&journal, "run.started").len(), 1, "the Run started once, on whichever node");
        let run = one(&journal, "run.started").run_id.clone().unwrap();
        assert_one_answer(&successor, &s, &run, &json!({"project_revision":"rev-12","seen_notes":1}));
        successor.stop().await;
    }).await.unwrap();
}

// The node dies with the handler's answer on the wire. Whether the answer
// reached the commit before the crash is not observable from outside and is
// not what the contract promises: the durable invariants hold either way. One
// state row, one identity, the committed state, and a Run that started once.
// @proves HK-15 HK-07 C-09
#[tokio::test]
async fn a_crash_with_the_answer_in_flight_leaves_one_committed_answer() {
    timeout(WAIT * 3, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let model = Model::start(vec![vec![]]).await;
        let hook = Hook::start().await;
        let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
        let engine = Engine::start_with_master(&root, &master).await;
        let s = session(&engine, "crash-in-flight").await;
        let cfg = config(&model, &workspace, json!([tracker(&engine, &hook, "fail")]));
        engine.send(&s, "r1", &cfg).await;
        let (mut stream, asked) = hook.accept().await;
        let event = asked["event_id"].as_str().filter(|id| !id.is_empty()).unwrap().to_owned();
        // The answer is written to the socket, then the node dies at once:
        // the answer is in flight and its commit has not been observed.
        let body = r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        engine.crash().await;
        // Whether the first node committed is a fact the database already has.
        let committed_first: i64 = {
            let db = Connection::open_with_flags(root.join("engine.db"), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            db.busy_timeout(Duration::from_secs(1)).unwrap();
            db.query_row("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'hook.applied'",
                params![s], |row| row.get(0)).unwrap()
        };
        assert!(committed_first <= 1, "at most one answer committed: {committed_first}");

        // The successor either finds the answer committed (HK-10: the handler
        // is not asked again for an event whose answer took effect) or asks
        // again and commits it once. Drive both to the same end.
        let successor = Engine::start_with_master(&root, &master).await;
        let (stream, next) = tokio::time::timeout(WAIT, hook.accept()).await
            .expect("the successor asks the handler");
        if next["event_id"] == event && next["payload"]["phase"] == "initial" && committed_first == 0 {
            // Not committed: the same event is asked again and answered the same.
            reply(stream, "200 OK", "Content-Type: application/json\r\n",
                r#"{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}"#).await;
            let before = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
            assert_eq!(before["payload"]["phase"], "before_step");
        } else {
            // Already committed: this is the successor's own boundary before
            // the model, and the handler is not re-asked for the event.
            assert_ne!(next["event_id"], event, "an answer that took effect is not asked again");
            reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        }
        let journal = successor.wait_ended(&s).await;
        assert_eq!(rows(&journal, "run.started").len(), 1, "the Run started once, on whichever node");
        let run = one(&journal, "run.started").run_id.clone().unwrap();
        assert_one_answer(&successor, &s, &run, &json!({"project_revision":"rev-12","seen_notes":1}));
        successor.stop().await;
    }).await.unwrap();
}
