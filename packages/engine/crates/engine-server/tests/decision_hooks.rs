//! The decision chain of one tool call through a real Engine, a real Local
//! Device and real HTTP hooks (HK-03 / HK-05 / HK-06 / HK-08).
//!
//! @scenario adjudicate-hook-fallback@09c99f2d753c7c7a
//! @proves HK-03 HK-04 HK-05 HK-06 HK-08 PM-21 PM-24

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

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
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
const PRODUCT: &str = "decision-hooks-fixture";
const AGENT: &str = "m";
const BEARER: &str = "synthetic-decision-hook-bearer";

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
    /// A single-node Engine with the Local Device allowed, so the file tools
    /// really run against the workspace.
    async fn start(root: &Path) -> Self {
        let config = root.join("engine.json");
        let database = root.join("engine.db");
        fs::write(&config, json!({
            "server": {
                "deployment_mode":"single", "host":"127.0.0.1", "port":0, "local_devices":"allow",
                // A pinned synthetic key: generating one costs seconds per start.
                "transport_key": fixture_transport_key::TRANSPORT_KEY_PEM,
                "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${DECISION_FIXTURE_MASTER}"}]},
                "local_runtime":{"profile_dir":root.join("runtime-profile"),
                    "device_executable":fixture_device_binary::device_binary(),"scope":{
                    "operations":["file.stat","file.read","file.write"],
                    "read_roots":[root],"write_roots":[root],"deny_roots":[],"allow_unsandboxed":true}},
            },
            "components": {"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth": {"allow_product_registration":true},
        }).to_string()).unwrap();
        let master = Zeroizing::new(base64::engine::general_purpose::STANDARD.encode(rand::random::<[u8; 32]>()));
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        if cfg!(windows) {
            command.env("TEMP", root).env("TMP", root).env("USERPROFILE", root);
        }
        let mut child = command
            .env("DECISION_FIXTURE_MASTER", master.as_str())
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
            .json(&json!({"product_id": PRODUCT, "name":"Decision hook fixture"}))
            .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let transport = RsaPublicKey::from_public_key_pem(registration["transport_public_key_pem"].as_str().unwrap()).unwrap();
        let database = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self { child, origin, http, token: jwt(private), transport, database }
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
            "SELECT type, content, seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
        ).unwrap().query_map(params![session, AGENT], |row| {
            Ok(Row { kind: row.get(0)?, content: serde_json::from_str(&row.get::<_, String>(1)?).unwrap(), seq: row.get(2)? })
        }).unwrap().map(|row| row.unwrap()).collect()
    }

    /// Wait until the agent's journal has a row of `kind`, then return it all.
    async fn wait_for(&self, session: &str, kind: &str) -> Vec<Row> {
        timeout(WAIT, async {
            loop {
                let rows = self.journal(session);
                if rows.iter().any(|row| row.kind == kind) {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap_or_else(|_| panic!("fixture did not persist {kind}"))
    }

    /// Every journal row of one agent of the session, in order.
    fn journal_of(&self, session: &str, agent: &str) -> Vec<Row> {
        self.database.prepare_cached(
            "SELECT type, content, seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
        ).unwrap().query_map(params![session, agent], |row| {
            Ok(Row { kind: row.get(0)?, content: serde_json::from_str(&row.get::<_, String>(1)?).unwrap(), seq: row.get(2)? })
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

    async fn stop(mut self) {
        self.child.stdin.as_mut().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(self.child.wait().await.unwrap().success());
    }
}

struct Row {
    kind: String,
    content: Value,
    seq: i64,
}

fn rows<'a>(journal: &'a [Row], kind: &str) -> Vec<&'a Row> {
    journal.iter().filter(|row| row.kind == kind).collect()
}

/// The text the model sees for a tool result (`message.content` is a string).
fn text(row: &Row) -> &str {
    row.content["message"]["content"].as_str().unwrap_or_else(|| panic!("no result text: {}", row.content["message"]))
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

/// Answers every `/v1/responses` from the scripted turns. Turns are keyed by
/// the agent that asks: a request whose tool list names `DispatchSubagent` is the
/// main agent's, any other is a subagent's (SA-08: the child's catalogue never
/// carries the dispatch tool). Each agent has its own turn counter, so the two
/// advance concurrently without stealing each other's script. A turn is a list
/// of tool calls; an empty list ends that agent's run with plain text.
struct Model {
    origin: String,
}

/// A turn list for one agent role.
type Turns = Vec<Vec<(&'static str, Value)>>;

/// Which script slot a model request belongs to. A single-agent test routes
/// everything to slot 0; a test that dispatches a child tells the agents apart
/// by something in the request itself, never by arrival order.
type Route = fn(&Value) -> usize;

impl Model {
    /// `script` is `[main turns, subagent turns]`. With `SINGLE` every request
    /// is the one agent's.
    async fn start(script: [Turns; 2], route: Route) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let origin = format!("http://{}/v1", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new((script, [0usize; 2], route)));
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

/// Read one `/v1/responses` request and answer it from the script.
/// Route every request to the one agent.
const SINGLE: Route = |_| 0;

async fn serve(mut socket: TcpStream, state: Arc<Mutex<([Turns; 2], [usize; 2], Route)>>) {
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
    let body: Value = serde_json::from_slice(&body).unwrap();
    let role = {
        let state = state.lock().await;
        (state.2)(&body)
    };
    let (calls, round) = {
        let mut state = state.lock().await;
        let round = state.1[role];
        state.1[role] += 1;
        (state.0[role].get(round).cloned().unwrap_or_default(), round)
    };
    let mut events = String::new();
    for (index, (name, arguments)) in calls.iter().enumerate() {
        events.push_str(&format!("event: response.output_item.done\ndata: {}\n\n", json!({
            "type":"response.output_item.done","output_index":index,
            "item":{"type":"function_call","call_id":format!("call-{role}-{round}-{index}"),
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
    /// Every callback this server has accepted, in arrival order.
    seen: std::sync::Mutex<Vec<Value>>,
}

impl Hook {
    async fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        Self { listener, endpoint, seen: std::sync::Mutex::new(Vec::new()) }
    }

    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    fn record(&self, body: &Value) {
        self.seen.lock().unwrap().push(body.clone());
    }

    /// Accept the next callback and answer it with `status` / `body`.
    async fn answer(&self, status: &'static str, body: &str) -> (String, Option<String>, Value) {
        let (stream, path, bearer, body_in) = receive(&self.listener).await;
        self.record(&body_in);
        reply(stream, status, "Content-Type: application/json\r\n", body).await;
        (path, bearer, body_in)
    }

}

fn flat_handler(engine: &Engine, hook: &Hook, event: &str, id: &str, path: &str, on_failure: &str) -> Value {
    json!({
        "id":id, "event":event, "mode":"sync", "url":format!("{}{path}", hook.endpoint),
        "headers":{"Authorization":seal(&engine.transport, &format!("Bearer {BEARER}"))},
        "timeout_s":5.0, "on_failure":on_failure,
    })
}

// ── adjudicate-hook-fallback ───────────────────────────────────────────────

/// The request configuration for one session, for the workspace at
/// `workspace`. `allow` is the write scope; a target outside it is an "unsure"
/// write (PM-22) the disposition table asks about (PM-24), which is where the
/// `approval` timing is consulted.
fn config(model: &Model, workspace: &Path, hooks: Value) -> Value {
    json!({
        "agent":{"name":AGENT,"model_policy":{"model_id":"fixture-model"},"tools":["Write"]},
        "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                   "max_retries":0,"base_url":model.origin}],
        "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"workspace-device","path":workspace}]},
        "permission":{"presence":"attended","attitude":"cautious","description":"decision hook fixture",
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

#[tokio::test]
async fn dispatch_model_selection_uses_the_final_pre_tool_arguments() {
    timeout(WAIT * 2, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let model = Model::start([
            vec![
                vec![("DispatchSubagent", json!({"template":"helper","task":"Hook will add a selection"}))],
                vec![("DispatchSubagent", json!({"template":"helper","task":"Hook will remove the selection","model":"child:high"}))],
                vec![],
            ],
            vec![vec![]],
        ], |request| usize::from(request["model"] == "hook-child")).await;
        let s = session(&engine, "dispatch-model-rewrite").await;
        let cfg = json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":["DispatchSubagent"]},
            "models":[
                {"id":"parent","name":"hook-parent","provider":"openai-responses","base_url":model.origin},
                {"id":"child","name":"hook-child","provider":"openai-responses","base_url":model.origin,
                 "thinking_levels":[{"id":"high"}]},
            ],
            "subagents":[{"name":"helper","description":"Hook selection fixture","model_policy":"automatic"}],
            "permission":{"preset":"readonly"},
            "hooks":[flat_handler(&engine, &hook, "pre_tool", "selection", "/pre", "deny")],
        });
        engine.send(&s, "r1", &cfg).await;
        let (_, _, added) = hook.answer("200 OK", r#"{"action":"rewrite","arguments":{"template":"helper","task":"Selected by hook","model":"child:high"}}"#).await;
        assert!(added["payload"]["arguments"].get("model").is_none());
        let (_, _, removed) = hook.answer("200 OK", r#"{"action":"rewrite","arguments":{"template":"helper","task":"Missing after hook"}}"#).await;
        assert_eq!(removed["payload"]["arguments"]["model"], "child:high");
        let journal = engine.wait_ended(&s).await;
        let dispatch = one(&journal, "tool.dispatched");
        let rewrite = one(&journal, "hook.applied");
        assert_eq!(dispatch.content["arguments_source"], json!({"hook_seq":rewrite.seq}));
        assert_eq!(rewrite.content["arguments"]["model"], "child:high");
        let rejected = rows(&journal, "tool.ended").into_iter()
            .find(|row| row.content["call_id"] == removed["payload"]["call_id"]).unwrap();
        assert_eq!(rejected.content["outcome"], "denied");
        assert!(text(rejected).contains("model: required for automatic subagent dispatch"));
    }).await.unwrap();
}

// @scenario adjudicate-hook-fallback@09c99f2d753c7c7a
// @proves HK-03 HK-04 HK-05 HK-06 HK-08 PM-21 PM-24
#[tokio::test]
async fn pre_tool_and_approval_hooks_decide_the_call_and_fail_closed() {
    timeout(WAIT * 4, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;

        // ── 1. A pre_tool `deny` is not dispatched, and nothing else is asked.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/a.txt", "never written"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "pre-deny").await;
        let guard = flat_handler(&engine, &hook, "pre_tool", "guard", "/pre", "deny");
        let cfg = config(&model, &workspace, json!([guard]));
        engine.send(&s, "r1", &cfg).await;
        let (path, bearer, body) = tokio::select! {
            answer = hook.answer("200 OK", r#"{"action":"deny","reason":"the assembly blocked it"}"#) => answer,
            _ = engine.wait_ended(&s) => panic!("the tool ran without consulting the declared pre_tool Hook"),
        };
        assert_eq!(path, "/pre");
        assert_eq!(bearer.as_deref(), Some(&*format!("Bearer {BEARER}")));
        // HK-02: the request names the call and carries no secret.
        let event_id = body["event_id"].as_str().filter(|id| !id.is_empty()).unwrap();
        assert_eq!(body, json!({
            "event":"pre_tool", "event_id":event_id, "session_id":s, "agent_id":AGENT,
            "payload":{"tool_name":"Write", "call_id":"call-0-0-0",
                "arguments":{"path":"allowed/a.txt","content":"never written"}},
        }));
        assert!(!body.to_string().contains(BEARER));
        let journal = engine.wait_ended(&s).await;
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied");
        assert!(rows(&journal, "tool.dispatched").is_empty(), "a denied call is never dispatched");
        assert_eq!(ended.content["deny_basis"]["responder"], "hook");
        assert_eq!(ended.content["deny_basis"]["hooks"][0]["id"], "guard");
        assert_eq!(ended.content["deny_basis"]["hooks"][0]["decision"], "deny");
        assert!(text(&ended).contains("The product hook denied this operation: the assembly blocked it"));
        assert!(!workspace.join("allowed/a.txt").exists());
        // HK-08: the hook call itself wrote nothing.
        assert!(journal.iter().all(|row| !row.kind.starts_with("hook")));

        // ── 2. One rewrites, one denies: the denial wins and nothing is dispatched.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/b.txt", "x"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "rewrite-and-deny").await;
        let cfg = config(&model, &workspace, json!([
            flat_handler(&engine, &hook, "pre_tool", "rewriter", "/rewrite", "pass"),
            flat_handler(&engine, &hook, "pre_tool", "denier", "/deny", "pass")]));
        engine.send(&s, "r2", &cfg).await;
        // Both are asked concurrently; answer whichever arrives, the verdict is the same.
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..2 {
            let (stream, path, _, _) = receive(&hook.listener).await;
            seen.insert(path.clone());
            let payload = if path.ends_with("/rewrite") {
                r#"{"action":"rewrite","arguments":{"path":"allowed/b.txt","content":"changed"}}"#
            } else {
                r#"{"action":"deny","reason":"the hook denied"}"#
            };
            reply(stream, "200 OK", "Content-Type: application/json\r\n", payload).await;
        }
        assert_eq!(seen, ["/deny", "/rewrite"].into_iter().map(str::to_owned).collect());
        let journal = engine.wait_ended(&s).await;
        assert_eq!(one(&journal, "tool.ended").content["outcome"], "denied");
        assert!(rows(&journal, "tool.dispatched").is_empty());
        assert!(!workspace.join("allowed/b.txt").exists());

        // ── 3. A rewrite is judged and executed with the rewritten arguments.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/c.txt", "original"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "rewrite").await;
        let cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "pre_tool", "sanitize", "/pre", "deny")]));
        engine.send(&s, "r3", &cfg).await;
        hook.answer("200 OK", r#"{"action":"rewrite","arguments":{"path":"allowed/c.txt","content":"rewritten"}}"#).await;
        let journal = engine.wait_ended(&s).await;
        let dispatched = one(&journal, "tool.dispatched");
        let rewrite = one(&journal, "hook.applied");
        assert_eq!(rewrite.content["arguments"], json!({"path":"allowed/c.txt","content":"rewritten"}));
        assert_eq!(dispatched.content["arguments_source"], json!({"hook_seq":rewrite.seq}));
        assert!(dispatched.content.get("arguments").is_none());
        assert_eq!(dispatched.content["allow_basis"]["rewritten_by"], "sanitize");
        assert_eq!(dispatched.content["allow_basis"]["hooks"][0]["decision"], "rewrite");
        // HK-04: the model's own arguments stay in model.call. (A run has one
        // model.call per model turn; the first is the one that named the call.)
        let declared = &rows(&journal, "model.call")[0].content["message"]["tool_calls"][0]["arguments"];
        assert_eq!(declared, &json!({"path":"allowed/c.txt","content":"original"}));
        assert_eq!(fs::read_to_string(workspace.join("allowed/c.txt")).unwrap(), "rewritten");

        // ── 4. A rewrite that fails the tool's validation is a pre_tool denial.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/d.txt", "x"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "invalid-rewrite").await;
        let cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "pre_tool", "sanitize", "/pre", "deny")]));
        engine.send(&s, "r4", &cfg).await;
        hook.answer("200 OK", r#"{"action":"rewrite","arguments":{"path":"allowed/d.txt"}}"#).await;
        let journal = engine.wait_ended(&s).await;
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied", "{}", ended.content);
        assert!(rows(&journal, "tool.dispatched").is_empty());
        assert_eq!(ended.content["deny_basis"]["rewritten_by"], "sanitize");

        // ── 5. Conflicting rewrites deny the call.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/e.txt", "x"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "conflicting-rewrites").await;
        let cfg = config(&model, &workspace, json!([
            flat_handler(&engine, &hook, "pre_tool", "a", "/a", "pass"),
            flat_handler(&engine, &hook, "pre_tool", "b", "/b", "pass"),
        ]));
        engine.send(&s, "r5", &cfg).await;
        let mut events = std::collections::BTreeSet::new();
        for _ in 0..2 {
            let (stream, path, _, callback) = receive(&hook.listener).await;
            assert_eq!(callback["event"], "pre_tool");
            events.insert(callback["event_id"].as_str().filter(|id| !id.is_empty()).unwrap().to_owned());
            let text = if path.ends_with("/a") { "from-a" } else { "from-b" };
            reply(stream, "200 OK", "Content-Type: application/json\r\n",
                &json!({"action":"rewrite","arguments":{"path":"allowed/e.txt","content":text}}).to_string()).await;
        }
        assert_eq!(events.len(), 1, "both handlers were called for the same event");
        let journal = engine.wait_ended(&s).await;
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied");
        assert!(text(&ended).contains("The pre-tool hooks returned conflicting argument rewrites."));
        assert!(rows(&journal, "tool.dispatched").is_empty());
        assert!(!workspace.join("allowed/e.txt").exists());

        // ── 6. pre_tool cannot release a call; the judgement still runs.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("out.txt", "outside scope"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "no-release").await;
        let cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "pre_tool", "guard", "/pre", "pass")]));
        engine.send(&s, "r6", &cfg).await;
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        // An out-of-scope write with a human present asks; the pass changed nothing.
        engine.wait_for(&s, "approval.started").await;
        assert!(rows(&engine.journal(&s), "tool.dispatched").is_empty());
        assert!(!workspace.join("out.txt").exists());

        // ── 7. An approval `allow` releases it: no approval, no card, the write runs.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("out.txt", "released"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "approval-allow").await;
        let approver = flat_handler(&engine, &hook, "approval", "approver", "/approval", "deny");
        let cfg = config(&model, &workspace, json!([approver]));
        engine.send(&s, "r7", &cfg).await;
        let (path, _, body) = tokio::select! {
            answer = hook.answer("200 OK", r#"{"action":"allow"}"#) => answer,
            _ = engine.wait_for(&s, "approval.started") => panic!("human approval opened before the declared approval Hook"),
        };
        assert_eq!(path, "/approval");
        assert_eq!(body["event"], "approval");
        assert!(body["event_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert_eq!(body["session_id"], s);
        assert_eq!(body["agent_id"], AGENT);
        assert_eq!(body["payload"]["requested_reviewer"], "human");
        assert_eq!(body["payload"]["tool_name"], "Write");
        assert_eq!(body["payload"]["call_id"], "call-0-0-0");
        assert!(body["payload"]["reason"].is_string());
        assert_eq!(body["payload"]["arguments"], json!({"path":"out.txt","content":"released"}));
        let journal = engine.wait_ended(&s).await;
        assert!(rows(&journal, "approval.started").is_empty(), "a released call opens no approval");
        let dispatched = one(&journal, "tool.dispatched");
        assert_eq!(dispatched.content["allow_basis"]["responder"], "hook");
        assert_eq!(dispatched.content["allow_basis"]["hooks"][0]["decision"], "allow");
        assert_eq!(fs::read_to_string(workspace.join("out.txt")).unwrap(), "released");

        // ── 8. One approval handler denies: refused, no card.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("out.txt", "refused"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "approval-deny").await;
        let cfg = config(&model, &workspace, json!([
            flat_handler(&engine, &hook, "approval", "yes", "/yes", "pass"), flat_handler(&engine, &hook, "approval", "no", "/no", "pass")]));
        engine.send(&s, "r8", &cfg).await;
        for _ in 0..2 {
            let (stream, path, _, _) = receive(&hook.listener).await;
            let payload = if path.ends_with("/yes") { r#"{"action":"allow"}"# } else { r#"{"action":"deny","reason":"not allowed"}"# };
            reply(stream, "200 OK", "Content-Type: application/json\r\n", payload).await;
        }
        let journal = engine.wait_ended(&s).await;
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied");
        assert!(rows(&journal, "approval.started").is_empty());
        assert!(rows(&journal, "tool.dispatched").is_empty());
        assert!(text(&ended).contains("The product hook denied this operation: not allowed"));
        assert_eq!(fs::read_to_string(workspace.join("out.txt")).unwrap(), "released", "a refused write leaves the file");

        // ── 9. All pass: the disposition table decides, so a human is asked.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("out2.txt", "asked"), vec![], vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "approval-pass").await;
        let cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "approval", "approver", "/approval", "deny")]));
        engine.send(&s, "r9", &cfg).await;
        hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        let journal = engine.wait_for(&s, "approval.started").await;
        let started = one(&journal, "approval.started");
        assert_eq!(started.content["reviewer"], "user");
        assert_eq!(started.content["reason"]["hooks"][0]["decision"], "pass", "HK-08: whoever was asked is on record");
        // The approval hook is not asked again while the call waits.
        assert!(tokio::time::timeout(Duration::from_millis(300), hook.listener.accept()).await.is_err());

        // ── 10. A timeout follows on_failure and is reported in plain words.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/f.txt", "x"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "timeout").await;
        let mut slow = flat_handler(&engine, &hook, "pre_tool", "slow", "/slow", "deny");
        slow["timeout_s"] = json!(0.3);
        let cfg = config(&model, &workspace, json!([slow]));
        engine.send(&s, "r10", &cfg).await;
        let (stream, _, _, _) = receive(&hook.listener).await;
        // Hold the reply past the declared timeout, then answer once: not retried.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let _ = reply(stream, "200 OK", "Content-Type: application/json\r\n", r#"{"action":"pass"}"#).await;
        let journal = engine.wait_ended(&s).await;
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied", "{}", ended.content);
        assert_eq!(ended.content["deny_basis"]["hooks"][0]["failure"], "timeout");
        assert_eq!(ended.content["deny_basis"]["hooks"][0]["decision"], "deny");
        let shown = text(&ended);
        assert!(
            shown.contains("The hook failed (timeout). The operation was denied by default."),
            "{shown}"
        );
        assert!(!workspace.join("allowed/f.txt").exists());

        // ── 11. on_failure: pass lets the same failure through.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/g.txt", "kept"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "invalid-response").await;
        let cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "pre_tool", "guard", "/pre", "pass")]));
        engine.send(&s, "r11", &cfg).await;
        hook.answer("200 OK", "not json").await;
        let journal = engine.wait_ended(&s).await;
        let basis = one(&journal, "tool.dispatched").content["allow_basis"].clone();
        assert_eq!(basis["hooks"], json!([{"id":"guard","decision":"pass","failure":"invalid response"}]));
        assert_eq!(fs::read_to_string(workspace.join("allowed/g.txt")).unwrap(), "kept");

        // ── 12. A call a rule denies is refused by the judgement; the approval hook is not asked.
        // The engine keeps no list of sensitive names of its own, so the env file is protected the
        // way anything else is: by a rule that says so.
        let hook = Hook::start().await;
        let model = Model::start([vec![write(".env", "SECRET=1"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "rule-denied").await;
        let mut cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "approval", "approver", "/approval", "deny")]));
        cfg["permission"]["rules"] = json!([{"tools":"Write","decision":"deny",
            "match":{"path_matches":".env"},"reason":"The env file is not the model's to write"}]);
        engine.send(&s, "r12", &cfg).await;
        let journal = engine.wait_ended(&s).await;
        let ended = one(&journal, "tool.ended");
        assert_eq!(ended.content["outcome"], "denied");
        assert_eq!(ended.content["deny_basis"]["source"], "rule");
        assert!(tokio::time::timeout(Duration::from_millis(300), hook.listener.accept()).await.is_err(),
            "a rule's deny never reaches the approval timing");
        assert!(!workspace.join(".env").exists());

        // ── 13. A call the judgement already allows never asks the approval hook.
        let hook = Hook::start().await;
        let model = Model::start([vec![write("allowed/h.txt", "in scope"), vec![]], vec![]], SINGLE).await;
        let s = session(&engine, "not-asked").await;
        let cfg = config(&model, &workspace, json!([flat_handler(&engine, &hook, "approval", "approver", "/approval", "deny")]));
        engine.send(&s, "r13", &cfg).await;
        let journal = engine.wait_ended(&s).await;
        assert_eq!(one(&journal, "tool.dispatched").content["allow_basis"]["source"], "path");
        assert!(tokio::time::timeout(Duration::from_millis(300), hook.listener.accept()).await.is_err());
        assert_eq!(fs::read_to_string(workspace.join("allowed/h.txt")).unwrap(), "in scope");

        engine.stop().await;
    }).await.expect("decision hook fixture completed within budget");
}



// ── subagent-hook-role ─────────────────────────────────────────────────────

// @scenario subagent-hook-role@f04c839f651a086e
// @proves HK-01 HK-02 HK-10 SA-08 DC-04
#[tokio::test]
async fn a_subagent_is_asked_with_its_own_agent_id_and_gets_its_own_notice() {
    timeout(WAIT * 4, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(&workspace).unwrap();
        fs::write(workspace.join("note.txt"), "child fixture").unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;

        // Main dispatches once and ends. The child reads the note and ends.
        let model = Model::start([
            vec![vec![("DispatchSubagent", json!({"template":"explore","task":"Read note.txt and report"}))], vec![]],
            vec![vec![("Read", json!({"path":"note.txt"}))], vec![]],
        ], |body| usize::from(body["tools"].as_array().is_some_and(|tools| {
            !tools.iter().any(|tool| tool["name"] == "DispatchSubagent")
        }))).await;
        let boundary = flat_handler(&engine, &hook, "step_boundary", "banner", "/boundary", "pass");
        let cfg = json!({
            "agent":{"name":AGENT,"model_policy":{"model_id":"fixture-model"},
                     "tools":["Read","DispatchSubagent"]},
            "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                       "max_retries":0,"base_url":model.origin}],
            "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
            "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"workspace-device","path":workspace}]},
            "permission":{"presence":"attended","attitude":"cautious","description":"subagent hook fixture",
                "paths":{"write":{"allow":["{workspace}/allowed"]}}},
            "subagents":[{"name":"explore","description":"Read the fixture note and report"}],
            "hooks":[boundary],
        });
        let s = session(&engine, "subagent-role").await;
        engine.send(&s, "r1", &cfg).await;

        const PASS: &str = r#"{"action":"pass"}"#;
        const NOTICE: &str = r#"{"action":"inject","title":"subagent notice","text":"for the subagent only"}"#;
        // The two agents advance concurrently. Use the callback's agent ID to
        // route the reply. Only the child's initial callback receives a notice.
        let mut child = None;
        let mut asked = Vec::new();
        {
            let both_ended = async {
                loop {
                    let ended: i64 = engine.database.query_row(
                        "SELECT count(DISTINCT agent_id) FROM journal
                         WHERE session_id=?1 AND type='run.ended'",
                        params![s], |row| row.get(0),
                    ).unwrap();
                    if ended == 2 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::pin!(both_ended);
            loop {
                let (stream, _, _, body) = tokio::select! {
                    callback = receive(&hook.listener) => callback,
                    _ = &mut both_ended => break,
                };
                assert_eq!(body["event"], "step_boundary");
                assert_eq!(body["session_id"], s);
                let agent = body["agent_id"].as_str().unwrap().to_owned();
                let phase = body["payload"]["phase"].as_str().unwrap().to_owned();
                let child_start = agent != AGENT && phase == "initial";
                asked.push((agent, phase));
                reply(stream, "200 OK", "Content-Type: application/json\r\n",
                    if child_start { NOTICE } else { PASS }).await;
                if child_start {
                    child = Some(body);
                }
            }
        }
        let child_start = child.expect("the subagent's start read point is asked");
        let child = child_start["agent_id"].as_str().unwrap().to_owned();
        // HK-01 / SA-08: the child's own agent ID identifies its callbacks.
        assert!(child.starts_with("c-"), "a child id is derived from the dispatch call: {child}");
        assert_ne!(child, AGENT, "the request names the child, not its parent");
        assert_eq!(child_start["session_id"], s);
        assert!(asked.contains(&(AGENT.to_owned(), "initial".to_owned())));
        assert!(asked.contains(&(child.clone(), "initial".to_owned())));
        assert!(asked.iter().all(|(agent, _)| agent == AGENT || *agent == child));

        // HK-10: the notice lands only in the child's context.
        let child_rows = engine.journal_of(&s, &child);
        let child_inputs = child_rows.iter().filter(|row| row.kind == "input.received")
            .map(|row| row.content.to_string()).collect::<Vec<_>>().join("\n");
        assert!(child_inputs.contains("for the subagent only"), "the child reads the notice");
        assert!(child_inputs.contains(r#""title":"subagent notice""#));
        let main_rows = engine.journal(&s);
        let main_inputs = main_rows.iter().filter(|row| row.kind == "input.received")
            .map(|row| row.content.to_string()).collect::<Vec<_>>().join("\n");
        assert!(!main_inputs.contains("for the subagent only"), "the parent's context never holds the child's notice");
        // The child really ran as a subagent: it read the note through its own tool.
        // DC-04: `Read` is trusted by its own read-only declaration — no rule
        // allowed it and nobody was asked — so it runs directly (PM-22).
        let read = one(&child_rows, "tool.dispatched");
        assert_eq!(read.content["allow_basis"]["source"], "readonly");
        assert!(child_rows.iter().all(|row| row.kind != "approval.started"), "a read-only call opens no approval");
        assert!(child_rows.iter().any(|row| row.kind == "run.ended"));
        engine.stop().await;
    }).await.expect("subagent hook fixture completed within budget");
}

#[tokio::test]
async fn flat_approval_hooks_identify_ai_review_and_distinguish_runs() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(workspace.join("allowed")).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;
        let reviewer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let session = session(&engine, "flat-ai-approval").await;
        let mut event_ids = std::collections::BTreeSet::new();
        for (index, contents) in ["first", "second"].into_iter().enumerate() {
            let model = Model::start([vec![write("reviewed.txt", contents), vec![]], vec![]], SINGLE).await;
            let approval = flat_handler(&engine, &hook, "approval", "approver", "/approval", "deny");
            let mut cfg = config(&model, &workspace, json!([approval]));
            cfg["permission"]["attitude"] = json!("ai_review");
            cfg["permission"]["reviewer"] = json!({
                "model":{"provider":"openai-responses", "name":"fixture-reviewer",
                    "base_url":format!("http://{}/v1", reviewer.local_addr().unwrap())},
                "timeout_s":30,
            });
            engine.send(&session, contents, &cfg).await;
            let (path, _, body) = tokio::select! {
                answer = hook.answer("200 OK", r#"{"action":"allow"}"#) => answer,
                _ = reviewer.accept() => panic!("the AI reviewer was contacted before the approval Hook"),
            };
            assert_eq!(path, "/approval");
            assert_eq!(body["event"], "approval");
            assert_eq!(body["session_id"], session);
            assert_eq!(body["agent_id"], AGENT);
            assert_eq!(body["payload"]["requested_reviewer"], "ai");
            let call_id = &body["payload"]["call_id"];
            let event_id = body["event_id"].as_str().filter(|id| !id.is_empty()).unwrap();
            assert!(event_ids.insert(event_id.to_owned()), "each Run has a distinct event ID");
            let journal = tokio::select! {
                _ = reviewer.accept() => panic!("the AI reviewer was contacted after the Hook approved"),
                journal = async {
                    loop {
                        let journal = engine.journal(&session);
                        if rows(&journal, "run.ended").len() == index + 1 { break journal; }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                } => journal,
            };
            assert!(rows(&journal, "approval.started").is_empty());
            let dispatched = rows(&journal, "tool.dispatched");
            assert_eq!(dispatched.len(), index + 1);
            assert_eq!(&dispatched.last().unwrap().content["call_id"], call_id);
            assert_eq!(fs::read_to_string(workspace.join("reviewed.txt")).unwrap(), contents);
        }
        engine.stop().await;
    }).await.unwrap();
}

// ── tool-hook-outbound-text-limit ──────────────────────────────────────────

/// The request configuration for the clipping case: a write inside the scope
/// is allowed outright (only `pre_tool` is asked), and a rule with a very long
/// reason asks about one named file (both timings are asked).
fn clip_config(model: &Model, workspace: &Path, hooks: Value, reason: &str) -> Value {
    json!({
        "agent":{"name":AGENT,"model_policy":{"model_id":"fixture-model"},"tools":["Write"]},
        "models":[{"id":"fixture-model","provider":"openai-responses","name":"fixture-model",
                   "max_retries":0,"base_url":model.origin}],
        "devices":{"list":[{"id":"workspace-device","type":"local","root":workspace}]},
        "workspaces":{"active":"fixture","list":[{"id":"fixture","device":"workspace-device","path":workspace}]},
        "permission":{"presence":"attended","attitude":"cautious","description":"clipping fixture",
            "paths":{"write":{"allow":[workspace]}},
            "rules":[{"tools":"Write","decision":"ask","match":{"path_matches":"asked.txt"},"reason":reason}]},
        "hooks": hooks,
    })
}

/// How many characters of `text` the wire shows, and whether it was flagged.
fn shown(body: &Value, field: &str) -> (usize, bool) {
    (body["payload"]["arguments"][field].as_str().unwrap().chars().count(), body["truncated"] == json!(true))
}

// @scenario tool-hook-outbound-text-limit@971b3728fbb2c929
// @proves HK-02 HK-04 HK-07 D-06
#[tokio::test]
async fn only_the_outbound_copy_is_clipped_and_a_resumed_approval_runs_the_full_action_once() {
    timeout(WAIT * 4, async {
        let dir = tempfile::tempdir().unwrap();
        let root = fixture_environment::fixture_root(dir.path());
        let workspace = root.join("workspace");
        fs::create_dir_all(&workspace).unwrap();
        let engine = Engine::start(&root).await;
        let hook = Hook::start().await;

        // ── 1. Four sizes through a real pre_tool callback. Only strings over
        //       8000 characters are shortened, and only in the request.
        for size in [7999usize, 8000, 8001, 16000] {
            let text = "x".repeat(size);
            let path = format!("clip-{size}.txt");
            let model = Model::start([vec![vec![("Write", json!({"path":path,"content":text}))]], vec![]], SINGLE).await;
            let s = session(&engine, &format!("clip-{size}")).await;
            let pre = flat_handler(&engine, &hook, "pre_tool", "guard", "/pre", "deny");
            let cfg = clip_config(&model, &workspace, json!([pre]), "unused");
            engine.send(&s, "r1", &cfg).await;
            let (_, _, body) = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
            let (shown, truncated) = shown(&body, "content");
            assert_eq!(shown, size.min(8000), "{size}: only the excess is cut");
            assert_eq!(truncated, size > 8000, "{size}: the top level says whether anything was cut");
            // The real call keeps its full content: the file holds every byte.
            let journal = engine.wait_ended(&s).await;
            let dispatched = &one(&journal, "tool.dispatched").content;
            assert_eq!(dispatched["arguments_source"], "model_call");
            let proposed = &rows(&journal, "model.call")[0].content["message"]["tool_calls"][0]["arguments"];
            assert_eq!(proposed["content"].as_str().unwrap().chars().count(), size,
                "{size}: the model fact retains the full arguments");
            assert_eq!(fs::read_to_string(workspace.join(path)).unwrap().chars().count(), size,
                "{size}: the tool ran on the full action");
        }

        // ── 2. A long approval reason is clipped in the request only. The
        //       approval keeps the whole reason and the whole action, and a
        //       resumed approval runs the tool once without asking the hooks again.
        let reason = "permission reason ".repeat(1000);
        let text = "original action ".repeat(1200);
        let model = Model::start([vec![vec![("Write", json!({"path":"asked.txt","content":text}))]], vec![]], SINGLE).await;
        let s = session(&engine, "clip-approval").await;
        let pre = flat_handler(&engine, &hook, "pre_tool", "pre", "/pre", "deny");
        let approval = flat_handler(&engine, &hook, "approval", "approver", "/approval", "deny");
        let cfg = clip_config(&model, &workspace, json!([pre, approval]), &reason);
        engine.send(&s, "r2", &cfg).await;
        let (path, _, pre_body) = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(path, "/pre");
        assert_eq!(pre_body["payload"]["arguments"]["content"].as_str().unwrap().chars().count(), 8000);
        assert_eq!(pre_body["truncated"], json!(true));
        let (path, _, approval_body) = hook.answer("200 OK", r#"{"action":"pass"}"#).await;
        assert_eq!(path, "/approval");
        assert_eq!(approval_body["payload"]["arguments"]["content"].as_str().unwrap().chars().count(), 8000);
        assert_eq!(approval_body["payload"]["reason"].as_str().unwrap().chars().count(), 8000);
        assert_eq!(approval_body["truncated"], json!(true));
        // The approval is complete: the whole action and the whole reason.
        let journal = engine.wait_for(&s, "approval.started").await;
        let started = one(&journal, "approval.started");
        assert_eq!(started.content["action"]["arguments"]["content"].as_str().unwrap().chars().count(), text.chars().count());
        assert_eq!(started.content["reason"]["reason"], json!(reason));
        assert!(rows(&journal, "tool.dispatched").is_empty(), "nothing runs before the approval");
        // Part 1 already made four callbacks on this server; what matters is
        // how many this call added: pre_tool then approval, once each.
        let before_this_call = 4;
        let asked_before = hook.count();
        assert_eq!(asked_before - before_this_call, 2, "pre_tool then approval, once each");

        // The human approves; the call resumes and runs the full action once.
        let block = started.content["block_id"].as_str().unwrap();
        engine.approve(&s, block).await;
        let journal = engine.wait_ended(&s).await;
        let dispatched = rows(&journal, "tool.dispatched");
        assert_eq!(dispatched.len(), 1, "the resumed approval dispatches exactly once");

        assert_eq!(dispatched[0].content, json!({"call_id":started.content["call_id"],"block_id":block}));
        assert_eq!(rows(&journal, "tool.ended").len(), 1, "the tool ends exactly once");
        assert_eq!(fs::read_to_string(workspace.join("asked.txt")).unwrap(), text,
            "the tool executed the full action, once, with nothing clipped");
        // HK-07 / D-06: a resumed approval is not asked again — only a call whose
        // conclusion was never committed asks again.
        assert_eq!(hook.count(), asked_before, "resumption asks no hook");
        assert!(tokio::time::timeout(Duration::from_millis(300), hook.listener.accept()).await.is_err());

        engine.stop().await;
    }).await.expect("outbound clipping fixture completed within budget");
}
