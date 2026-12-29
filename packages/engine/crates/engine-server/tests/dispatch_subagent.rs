//! A real Engine process, signed session requests, and a scripted Responses HTTP peer.

#[path = "dispatch_subagent/admission.rs"]
mod admission;
#[path = "dispatch_subagent/agent_name.rs"]
mod agent_name;
#[path = "dispatch_subagent/budget_keys.rs"]
mod budget_keys;
#[path = "dispatch_subagent/budget.rs"]
mod budget;
#[path = "dispatch_subagent/catalogue.rs"]
mod catalogue;
#[path = "dispatch_subagent/model_selection.rs"]
mod model_selection;
#[path = "dispatch_subagent/permission.rs"]
mod permission;
#[cfg(target_os = "macos")]
#[path = "dispatch_subagent/process_replay.rs"]
mod process_replay;
#[path = "dispatch_subagent/redaction.rs"]
mod redaction;
#[path = "dispatch_subagent/resume.rs"]
mod resume;
#[path = "dispatch_subagent/result_limits.rs"]
mod result_limits;
#[path = "dispatch_subagent/status.rs"]
mod status;
#[path = "dispatch_subagent/stop.rs"]
mod stop;
#[path = "engine_fixture_support/dispatch_responses.rs"]
mod dispatch_responses;
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{
    fs,
    path::PathBuf,
    process::Stdio,
    time::{Duration, SystemTime},
};

use anywhere_engine_store::store::{
    ChildConfigUpdate, ChildPermission, ChildResume, ToolDeliveryAction,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dispatch_responses::{Responses, Turn, event};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    time::{sleep, timeout},
};

const BUDGET: Duration = Duration::from_secs(30);
const PRODUCT: &str = "fixture-dispatch";
// Store role matters even when the main agent's ID resembles a generated child ID.
const MAIN: &str = "c-primary";
const TOOL: &str = "DispatchSubagent";
const CALL: &str = "call-77";
const PARENT_SEED: &str = "Delegate one synthetic research task";
const CHILD_TASK: &str = "Report the fixture result";
const CHILD_TITLE: &str = "查日志";
const CHILD_RESULT: &str = "Child completed the fixture task";
#[cfg(feature = "database-contract-tests")]
const SQLITE_JOURNAL_READS: &str = "sqlite-journal-reads";

struct Engine {
    process: Child,
    db: Connection,
    _dir: TempDir,
    client: Client,
    url: String,
    token: String,
}

impl Engine {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self::write_config(&dir, json!({
            "deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
        }));
        Self::launch(dir, None).await
    }

    fn write_config(dir: &TempDir, server: Value) {
        let database = dir.path().join("dispatch.db");
        // Every fixture and its restarts share one fixed transport identity.
        let mut server = server;
        server["transport_key"] = json!(fixture_transport_key::TRANSPORT_KEY_PEM);
        fs::write(dir.path().join("engine.json"), json!({
            "server":server,
            "components":{"store":{"type":"sqlite","config":{"path":database}},"message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true}
        }).to_string()).unwrap();
    }

    /// The same fixture with a Local Device runtime bound to one directory, so
    /// file tools are published and a child can open an approval. The directory
    /// lives under the Engine's own temporary root and `restart` reuses the
    /// written configuration.
    async fn start_with_local_device() -> (Self, PathBuf) {
        Self::start_with_local_scope(json!({
            "operations":["file.stat","file.read","file.write"], "allow_unsandboxed":true,
        })).await
    }

    async fn start_with_local_scope(mut scope: Value) -> (Self, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let device = dir.path().join("device");
        fs::create_dir(&device).unwrap();
        // `tempdir` already provides an absolute path. Windows canonicalize
        // returns a verbatim path, which is not a Device protocol path.
        for key in ["read_roots", "write_roots"] {
            if scope.get(key).is_none() {
                scope[key] = json!([device]);
            }
        }
        scope["deny_roots"] = json!([]);
        Self::write_config(&dir, json!({
            "deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"allow",
            "local_runtime":{"profile_dir":dir.path().join("runtime-profile"),
                "device_executable":fixture_device_binary::device_binary(),"scope":scope},
        }));
        let engine = Self::launch(dir, None).await;
        (engine, device)
    }

    async fn launch(dir: TempDir, token: Option<String>) -> Self {
        let database = dir.path().join("dispatch.db");
        let config = dir.path().join("engine.json");
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command
            .env_clear().envs(fixture_environment::system_environment())
            .current_dir(dir.path())
            .arg("--config")
            .arg(config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if cfg!(windows) {
            command.env("TEMP", dir.path()).env("TMP", dir.path()).env("USERPROFILE", dir.path());
        }
        #[cfg(feature = "database-contract-tests")]
        {
            let counts = dir.path().join(SQLITE_JOURNAL_READS);
            if counts.is_file() {
                command.env("ANYWHERE_TEST_SQLITE_JOURNAL_READS", counts.canonicalize().unwrap());
            }
        }
        let mut process = command.spawn().expect("start isolated Engine");
        let mut announced = String::new();
        timeout(
            BUDGET,
            BufReader::new(process.stdout.take().unwrap()).read_line(&mut announced),
        )
        .await
        .unwrap()
        .unwrap();
        let url = announced
            .trim_end()
            .strip_prefix("Engine started: ")
            .expect("Engine listener")
            .to_owned();
        let client = Client::builder()
            .no_proxy()
            // Model turns and durable-state checks can span the listener's
            // idle deadline. Use a fresh connection for each fixture request.
            .pool_max_idle_per_host(0)
            .timeout(BUDGET)
            .build()
            .unwrap();
        let token = match token {
            Some(token) => token,
            None => register_product(&client, &url, PRODUCT).await,
        };
        // Keep fixture queries read-only at the SQL level, while allowing SQLite's
        // pager to handle a rollback journal when it races a writer in this test DB.
        let db = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db.pragma_update(None, "query_only", true).unwrap();
        Self {
            process,
            db,
            _dir: dir,
            client,
            url,
            token,
        }
    }

    async fn post_response(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.post_as(&self.token, path, body).await
    }

    async fn post_as(&self, token: &str, path: &str, body: Value) -> (StatusCode, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .unwrap();
        (response.status(), response.json().await.unwrap())
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let (status, body) = self.post_response(path, body).await;
        assert!(status.is_success(), "{path}: {status} {:?}", body["error"]);
        body
    }

    async fn stop_subagent(&self, session: &str, agent: &str) -> (StatusCode, Value) {
        self.post_response(
            "/v1/sessions/subagents/stop",
            json!({"session_id":session,"agent_id":agent}),
        )
        .await
    }

    async fn submit_first_message(&self, case: &str, config: Value) -> String {
        let created = self
            .post("/sessions/create", json!({"main_agent_id":MAIN,"request_id":case}))
            .await;
        let session = created["session_id"].as_str().unwrap().to_owned();
        let receipt = self.post("/sessions/inputs/submit", json!({
            "session_id":session,"request_id":"initial",
            "input":{"kind":"message","text":PARENT_SEED},"config":config,
        })).await;
        assert_eq!(receipt, json!({"request_id":"initial","status":"accepted"}));
        session
    }

    fn journal(&self, session: &str, agent: &str) -> Vec<Fact> {
        self.db
            .prepare_cached(
                "SELECT seq, type, content, source_key, delivery_digest, commit_first_seq
                 FROM journal WHERE session_id=?1 AND agent_id=?2 ORDER BY seq",
            )
            .unwrap()
            .query_map([session, agent], |row| {
                let content: String = row.get(2)?;
                Ok(Fact {
                    seq: row.get(0)?,
                    kind: row.get(1)?,
                    content: serde_json::from_str(&content).unwrap(),
                    key: row.get(3)?,
                    delivery_digest: row.get(4)?,
                    commit_first_seq: row.get(5)?,
                })
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn returned(&self, session: &str) -> Option<Value> {
        let raw: Option<String> = self.db.query_row(
            "SELECT json_object('request_id',request_id,'title',title,'body',body,'wake',wake,'origin',json(origin))
             FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='subagent_result'",
            [session, MAIN], |row| row.get(0),
        ).optional().unwrap();
        raw.map(|raw| serde_json::from_str(&raw).unwrap())
    }

    async fn restart(mut self) -> Self {
        self.process.start_kill().unwrap();
        timeout(BUDGET, self.process.wait()).await.unwrap().unwrap();
        drop(self.db);
        Self::launch(self._dir, Some(self.token)).await
    }

    async fn stop(mut self) {
        self.process
            .stdin
            .take()
            .unwrap()
            .write_all(b"shutdown\n")
            .await
            .unwrap();
        assert!(
            timeout(BUDGET, self.process.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

async fn register_product(client: &Client, url: &str, product_id: &str) -> String {
    let registered: Value = client
        .post(format!("{url}/v1/products"))
        .json(&json!({"name":"Dispatch fixture","product_id":product_id}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(registered["product_id"], product_id);
    let key = RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap())
        .unwrap();
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss":product_id,"aud":"anywhere-engine","iat":now,"exp":now+300,
            "product_auth_version":"1","product_key_version":"1"
        })
        .to_string(),
    );
    let public = format!("{header}.{claims}");
    let signature = SigningKey::<Sha256>::new(key).sign(public.as_bytes());
    format!("{public}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

struct Fact {
    seq: i64,
    kind: String,
    content: Value,
    key: Option<String>,
    delivery_digest: Option<String>,
    commit_first_seq: Option<i64>,
}

/// Two journal rows belong to one commit when a later row's commit marker
/// closes an interval that spans both: `commit_first_seq` names the first row
/// of the batch that row ends. Only the batch's last row carries the marker.
fn same_commit(rows: &[Fact], first: &Fact, second: &Fact) -> bool {
    rows.iter()
        .filter(|row| row.seq >= second.seq)
        .filter_map(|row| row.commit_first_seq.map(|start| (start, row.seq)))
        .any(|(start, end)| start <= first.seq && first.seq <= end && start <= second.seq && second.seq <= end)
}

fn one<'a>(rows: &'a [Fact], kind: &str) -> &'a Fact {
    let mut matching = rows.iter().filter(|row| row.kind == kind);
    let row = matching
        .next()
        .unwrap_or_else(|| panic!("missing {kind} fact"));
    assert!(matching.next().is_none(), "multiple {kind} facts");
    row
}

async fn eventually<T>(description: &str, mut read: impl FnMut() -> Option<T>) -> T {
    timeout(BUDGET, async {
        loop {
            if let Some(value) = read() {
                return value;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing persisted {description}"))
}

// @scenario subagent-dispatch-catalogue-selection@f84aef83ab1b79e4
#[tokio::test]
async fn catalogue_dispatch_sends_the_selected_model_and_thinking_level() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine.post("/sessions/create", json!({"request_id":"catalogue-child","main_agent_id":MAIN})).await;
    let session = created["session_id"].as_str().unwrap();
    let mut child = model.model("catalogue-child", "child-wire-model");
    child["label"] = json!("Reviewer");
    child["description"] = json!("Read <reports>");
    child["input_types"] = json!(["text", "image"]);
    child["thinking_levels"] = json!([
        {"id":"medium","extra_body":{"reasoning":{"effort":"medium"},"private_marker":"private-option"}},
        {"id":"high","extra_body":{"reasoning":{"effort":"high"}}}
    ]);
    child["default_thinking_level"] = json!("medium");
    child["context_window_tokens"] = json!(32000);
    let mut parent_model = model.model("catalogue-parent", "parent-wire-model");
    parent_model["context_window_tokens"] = json!(64000);
    let send = |request_id: &str, text: &str, config: Value| json!({
        "session_id":session,"request_id":request_id,"input":{"kind":"message","text":text},"config":config,
    });
    let config = |models: Value, child_id: &str| json!({
        "agent":{"model_policy":{"model_id":"catalogue-parent"},"tools":[TOOL,"SendSubagentMessage"]},
        "models":models,
        "subagent_model_ids":[child_id],
        "permission":{"preset":"readonly"},
        "subagents":[
            {"name":"explore","description":"Read the synthetic task","model_policy":"automatic"},
            {"name":"fixed","description":"Review the synthetic result","model_policy":{"model_id":child_id,"thinking_level":"medium"}},
            {"name":"inherit","description":"Summarize the synthetic result","model_policy":"inheritFixed"},
        ],
    });
    let receipt = engine.post("/sessions/inputs/submit", send("initial", PARENT_SEED, config(
        json!([parent_model, child]),
        "catalogue-child",
    ))).await;
    assert_eq!(receipt["status"], "accepted");
    let parent = model.next().await;
    assert_eq!(parent.request["model"], "parent-wire-model");
    let declaration = tools(&parent.request).iter().find(|tool| tool["name"] == TOOL).unwrap();
    assert_eq!(declaration["parameters"]["properties"]["model"]["type"], "string");
    assert!(declaration["parameters"]["properties"].get("model_id").is_none());
    assert!(declaration["parameters"]["properties"].get("thinking_level").is_none());
    let description = declaration["description"].as_str().unwrap();
    let directory = model_directory(&parent.request, "model_init");
    // CF-19: one copyable spelling per entry — a unique display name shows no id.
    let expected_catalogue = concat!(
        "### Available models for subagents\n\n",
        "For automatic selection, use a listed `model:level` choice (for example `Reviewer:medium`).\n\n",
        "- **`Reviewer`**\n",
        "  - Use: Read \\&lt;reports\\&gt;\n",
        "  - Context window: 32000 tokens\n",
        "  - Input types: `text`, `image`\n",
        "  - Model choices: `Reviewer:medium`, `Reviewer:high`",
    );
    assert!(directory.contains(expected_catalogue), "{directory}");
    assert!(!directory.contains("Model ID"), "a unique display name hides the id: {directory}");
    assert!(!description.contains("catalogue-child"));
    assert!(!description.contains(&model.url));
    assert!(!directory.contains(&model.url));
    assert!(!directory.contains("private-option"));
    let details = engine.post("/v1/sessions/context", json!({"session_id":session,"agent_id":MAIN})).await;
    assert_eq!(details["projection_status"], "available");
    let reminder = details["entries"].as_array().unwrap().iter()
        .find(|entry| entry["role"] == "system-reminder" && entry["kind"] == "model_init").unwrap();
    assert!(reminder["content"].as_str().unwrap().contains("### Available models for subagents"));
    assert_eq!(model_directory(&details["wire"]["request"], "model_init"), directory);
    assert!(!details["system_messages"].to_string().contains("Available models for subagents"));
    let system_xml = |request: &Value| {
        request["input"].as_array().unwrap().iter()
            .filter(|entry| entry["role"] == "system")
            .filter_map(|entry| entry["content"].as_str())
            .find(|text| text.starts_with("<available-subagent-templates>"))
            .expect("available subagent definitions in the system prompt")
            .to_owned()
    };
    let model_xml = system_xml(&parent.request);
    assert!(model_xml.contains(r#"name="explore" label="explore" model-selection="automatic""#));
    assert!(model_xml.contains(r#"name="fixed" label="fixed" model-selection="fixed" model-id="catalogue-child" thinking-level="medium""#));
    assert!(model_xml.contains(r#"name="inherit" label="inherit" model-selection="inheritFixed""#));
    assert_eq!(system_xml(&details["wire"]["request"]), model_xml);
    let preview_xml = details["system_messages"].as_array().unwrap().iter()
        .find(|entry| entry["source"] == "product").unwrap();
    assert_eq!(preview_xml["content"], model_xml);
    parent.dispatch("unknown-name", &json!({
        "template":"explore","task":CHILD_TASK,"model":"Nope:high",
    }));
    let parent = model.next().await;
    let refused = model_tool_result(&parent.request, "unknown-name");
    assert!(refused.contains("invalid_params"), "{refused}");
    assert!(refused.contains("model: no subagent model named \\\"Nope\\\"; choose from: Reviewer"), "{refused}");
    parent.dispatch("outside-scope", &json!({
        "template":"explore","task":CHILD_TASK,"model":"catalogue-parent:high",
    }));
    let parent = model.next().await;
    let refused = model_tool_result(&parent.request, "outside-scope");
    assert!(refused.contains("invalid_params"), "{refused}");
    assert!(refused.contains("model: no subagent model named \\\"catalogue-parent\\\""), "{refused}");
    parent.dispatch(CALL, &json!({"template":"explore","task":CHILD_TASK,"model":"catalogue-child:high"}));
    let first = model.next().await;
    let (parent, child) = if first.request["model"] == "parent-wire-model" {
        let result = model_tool_result(&first.request, CALL);
        assert!(result.contains("dispatched"), "the requested catalogue selection must dispatch: {result}");
        (first, model.next().await)
    } else {
        (model.next().await, first)
    };
    assert_eq!(child.request["model"], "child-wire-model");
    assert_eq!(child.request["reasoning"]["effort"], "high");
    assert!(!child.request["input"].to_string().contains("Available models for subagents"));
    assert!(child.request["input"].to_string().contains(CHILD_TASK));
    assert!(model_tool_result(&parent.request, CALL).contains("dispatched"));
    let opening = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let active = &opening["snapshot"]["subagents"][0];
    assert_eq!(active["status"], "running");
    assert_eq!(active["parent_call_id"], CALL);
    assert_eq!(active["result_preview"], "");
    let mut events = session_events::SessionEvents::subscribe(
        &engine.client, &engine.url, &engine.token, session, &opening["observation_cursor"], BUDGET,
    ).await;
    events.until(|event, _| event == "live_snapshot").await;
    child.finish(CHILD_RESULT);
    let returned = eventually("child result", || engine.returned(session)).await;
    let child_id = returned["origin"]["agent_id"].as_str().unwrap();
    let rows = engine.journal(session, child_id);
    assert_eq!(one(&rows, "run.ended").content["outcome"], "completed");
    let applied = rows.iter()
        .find_map(|row| (row.kind == "input.received").then(|| row.content.get("config")).flatten())
        .expect("the first task commits the child's effective configuration");
    assert_eq!(applied["agent_name"], "explore");
    assert_eq!(applied["model"]["id"], "catalogue-child");
    assert!(applied.get("agent").is_none(), "child facts carry the child identity, without a copy of the parent declaration");
    assert!(applied.get("models").is_none(), "only the frozen model belongs in the child configuration");
    assert!(applied.get("subagent_model_ids").is_none());
    let directory = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let children = &directory["snapshot"]["subagents"];
    assert_eq!(children[0]["agent_id"], child_id);
    assert_eq!(children[0]["result_preview"], CHILD_RESULT);
    let (_, updated) = events.until(|event, data| {
        event == "update" && data["subagent_changes"]["upsert"][0]["result_preview"] == CHILD_RESULT
    }).await;
    assert_eq!(updated["snapshot"]["subagents"], json!([]));
    assert_eq!(&updated["subagent_changes"]["upsert"], children);
    drop(events);
    let mut resumed = session_events::SessionEvents::subscribe(
        &engine.client, &engine.url, &engine.token, session, &opening["observation_cursor"], BUDGET,
    ).await;
    let (_, recovered) = resumed.until(|event, data| {
        event == "update" && data["subagent_changes"]["upsert"][0]["result_preview"] == CHILD_RESULT
    }).await;
    assert_eq!(recovered["snapshot"]["subagents"], json!([]));
    assert_eq!(&recovered["subagent_changes"]["upsert"], children);
    let read = engine.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":child_id})).await;
    let agent = &read["snapshot"]["agents"][0];
    assert_eq!(agent["agent_id"], child_id);
    assert_eq!(agent["model"]["id"], "catalogue-child");
    assert_eq!(agent["model"]["thinking_level"], "high");
    parent.finish("Parent finished");
    let parent = model.next().await;
    assert!(parent.request["input"].to_string().contains(CHILD_RESULT));
    parent.finish("Parent read the child result");
    let parent_rows = eventually("parent to finish reading the child result", || {
        let rows = engine.journal(session, MAIN);
        (rows.iter().filter(|row| row.kind == "run.ended").count() == 2).then_some(rows)
    }).await;
    assert_eq!(parent_rows.iter().filter(|row| row.kind == "input.received"
        && row.content["request_id"] == returned["request_id"]).count(), 1);

    // Change the definition and remove the original child model from the
    // parent's catalogue. Follow-up still uses the child's frozen selection.
    let mut replacement = model.model("replacement", "replacement-wire-model");
    replacement["context_window_tokens"] = json!(96000);
    replacement["description"] = json!("Compare implementation options");
    replacement["thinking_levels"] = json!([{"id":"medium"}]);
    engine.post("/sessions/inputs/submit", send("followup", "Send a follow-up task", config(
        json!([parent_model, replacement]),
        "replacement",
    ))).await;
    let parent = model.next().await;
    assert_eq!(parent.request["model"], "parent-wire-model");
    let directory = model_directory(&parent.request, "model_switch");
    assert!(directory.contains("replacement"));
    assert!(directory.contains("- **`replacement-wire-model`**"));
    assert!(directory.contains("  - Use: Compare implementation options"));
    assert!(!directory.contains("default_thinking_level"));
    assert!(!directory.contains("catalogue-child"));
    assert!(!directory.contains("catalogue-parent"));
    parent.tool("missing-followup-level", "SendSubagentMessage", &json!({
        "agent_id":child_id,"task_title":"Follow-up","task":FOLLOW_UP,"model":"replacement:",
    }));
    let parent = model.next().await;
    let refused = model_tool_result(&parent.request, "missing-followup-level");
    assert!(refused.contains("invalid_params"), "{refused}");
    parent.tool("outside-followup", "SendSubagentMessage", &json!({
        "agent_id":child_id,"task_title":"Follow-up","task":FOLLOW_UP,"model":"catalogue-parent:high",
    }));
    let parent = model.next().await;
    let refused = model_tool_result(&parent.request, "outside-followup");
    assert!(refused.contains("invalid_params"), "{refused}");
    assert!(refused.contains("model: no subagent model named \\\"catalogue-parent\\\""), "{refused}");
    parent.tool("followup-call", "SendSubagentMessage", &json!({
        "agent_id":child_id,"task_title":"Follow-up","task":FOLLOW_UP,
    }));
    let first = model.next().await;
    let (parent, child) = if first.request["model"] == "parent-wire-model" {
        assert!(model_tool_result(&first.request, "followup-call").contains("sent"));
        (first, model.next().await)
    } else {
        (model.next().await, first)
    };
    assert!(model_tool_result(&parent.request, "followup-call").contains("sent"));
    assert_eq!(child.request["model"], "child-wire-model");
    assert_eq!(child.request["reasoning"]["effort"], "high");
    assert!(child.request["input"].to_string().contains(FOLLOW_UP));
    let directory = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let children = &directory["snapshot"]["subagents"];
    assert_eq!(children[0]["status"], "running");
    assert_eq!(children[0]["result_preview"], "");
    let window: i64 = engine.db.query_row(
        "SELECT json_extract(config, '$.context.window') FROM view_agent WHERE session_id=?1 AND agent_id=?2",
        params![session, child_id], |row| row.get(0),
    ).unwrap();
    assert_eq!(window, 32000);
    child.finish("Child completed the follow-up");
    let rows = eventually("second child conclusion", || {
        let rows = engine.journal(session, child_id);
        (rows.iter().filter(|row| row.kind == "run.ended").count() == 2).then_some(rows)
    }).await;
    assert!(rows.iter().filter(|row| row.kind == "run.ended")
        .all(|row| row.content["outcome"] == "completed"));
    let directory = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let children = &directory["snapshot"]["subagents"];
    assert_eq!(children[0]["result_preview"], "Child completed the follow-up");
    parent.finish("Parent finished the follow-up");
    engine.stop().await;
}

#[tokio::test]
async fn model_init_supersedes_the_catalogue_in_copied_background() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let created = engine.post("/sessions/create", json!({
        "request_id":"copied-catalogue",
        "main_agent_id":MAIN,
        "background_messages":[
            {"role":"system-reminder","kind":"model_init","title":"Current Model",
             "content":"<subagent-models>\n[{\"id\":\"historical-model\"}]\n</subagent-models>"},
            {"role":"system-reminder","kind":"injection_footer","content":"End of copied context"}
        ],
    })).await;
    let session = created["session_id"].as_str().unwrap();
    let selected = model.model("target-model", "target-wire-model");
    let allowed = model.model("target-child", "target-child-wire-model");
    let receipt = engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"target-message","input":{"kind":"message","text":"Start the side chat"},
        "config":{
            "agent":{"model_policy":{"model_id":"target-model"},"tools":[TOOL]},
            "models":[selected,allowed],
            "permission":{"preset":"readonly"},
            "subagents":[{"name":"explore","description":"Read a synthetic task"}]
        },
    })).await;
    assert_eq!(receipt["status"], "accepted");
    let turn = model.next().await;
    let reminders: Vec<_> = turn.request["input"].as_array().unwrap().iter()
        .filter_map(|entry| entry["content"].as_str())
        .filter(|text| text.starts_with("<system-reminder kind=\"model_init\""))
        .collect();
    let [background, current] = reminders.as_slice() else {
        panic!("expected copied and current model reminders");
    };
    assert!(background.contains("historical-model"));
    assert!(current.contains("target-child"));
    assert!(!current.contains("historical-model"));
    turn.finish("Side chat finished");
    eventually("side chat completion", || {
        engine.journal(session, MAIN).into_iter().find(|row| row.kind == "run.ended")
    }).await;
    engine.stop().await;
}

fn model_directory<'a>(request: &'a Value, kind: &str) -> &'a str {
    let prefix = format!("<system-reminder kind=\"{kind}\"");
    request["input"].as_array().unwrap().iter()
        .filter(|entry| entry["role"] == "user")
        .filter_map(|entry| entry["content"].as_str())
        .rfind(|text| text.starts_with(&prefix))
        .expect("main agent receives the requested model reminder")
}

fn tools(request: &Value) -> &[Value] {
    request["tools"].as_array().map_or(&[], Vec::as_slice)
}

fn model_tool_result(request: &Value, call_id: &str) -> String {
    request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .expect("model tool result")
        .to_owned()
}

// @scenario fork-session@e692c12877f4135b
// @scenario dispatch-subagent@c989245163f8fe31
// @scenario system-prompt-assembly@325fac7dfde55ed7
// @scenario archive-child-target-rejected@2b7582e37302a035
// @scenario archive-pending@164cd7e12adc6bd9
// @scenario model-identity-roundtrip@270dafce6a0b3c74
// @scenario journal-order-and-fields@2728028b20bbd983
// @scenario delegation-inflight-boundaries@745844b76ee5dc89
// @scenario orchestration-tools@fccd9826318ac5ed
// @scenario orchestration-role-isolation@2b38f330a08ab988
// @scenario orchestration-rejects@cfef7db57c2a3156
// @proves CF-22 SA-01 SA-02 SA-03 SA-04 SA-11 SA-14 BL-01 BL-02 BL-04 BL-09 PM-25 TL-15 O-02
#[tokio::test]
// @scenario agent-directory@67cb228d54318989
// @scenario inbox-handover-to-timeline@e75ba943e9beeb7a
async fn dispatches_once_and_reads_the_return_at_an_ordinary_boundary() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let permission = json!({"preset":"readonly_deny","name":"Review mode"});
    let definitions = json!([{
        "name":"explore","label":"探索者","description":"Explore one synthetic task",
        "model_policy":{"model_id":"fixed-child-id"},"tools":[TOOL],"permission":permission,
    }]);
    let parent_model = model.model("fixed-parent-id", "parent-model");
    let child_model = model.model("fixed-child-id", "child-model");
    let session = engine
        .submit_first_message(
            "explicit-read",
            json!({
                "agent":{"model_policy":{"model_id":"fixed-parent-id"},"tools":["Read"]},
                "models":[parent_model,child_model],
                "subagents":definitions,
                "permission":{"preset":"workspace_default"},
            }),
        )
        .await;
    let benchmark = model.next().await;
    // The explicit `Read` is listed even with no Device or workspace (DV-01):
    // the inventory is fixed by `tools`, and the missing workspace refuses the
    // call when it is prepared rather than hiding the tool.
    assert_eq!(
        tools(&benchmark.request).iter().map(|tool| tool["name"].as_str().unwrap()).collect::<Vec<_>>(),
        ["Read"],
        "the explicit Read is listed without a Device"
    );
    let arguments =
        json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK,"inherit_context":true});
    benchmark.dispatch("forged-excluded", &arguments);
    let denied = model.next().await;
    assert!(
        model_tool_result(&denied.request, "forged-excluded").contains("configured tool catalogue")
    );
    denied.finish("Read-only fixture complete");
    let rows = eventually("benchmark terminal", || {
        let rows = engine.journal(&session, MAIN);
        rows.iter()
            .any(|row| row.kind == "run.ended")
            .then_some(rows)
    })
    .await;
    assert!(!rows.iter().any(|row| row.kind == "tool.dispatched"));
    let denied = one(&rows, "tool.ended");
    assert_eq!(denied.content["outcome"], "denied");
    assert_eq!(denied.content["deny_basis"]["source"], "tool_registry");

    let workspaces = json!({"active":"work","list":[{"id":"work","device":"fixture-device","path":"/fixture/root"}]});
    let session = engine.submit_first_message("dispatch", json!({
        "agent":{"model_policy":{"model_id":"fixed-parent-id"},"tools":[TOOL]},
        "models":[parent_model,child_model],"subagents":definitions,
        "permission":{"preset":"workspace_default","name":"Parent mode","description":"Parent workspace policy",
            "paths":{"write":{"deny":["{workspace}/read-only"]},"read":{"deny":["{workspace}/private"]}},
            "rules":[{"tools":"Write","decision":"deny","agents":"*"}]},
        "workspaces":workspaces,"devices":{"list":[{"id":"fixture-device","type":"local","root":"/fixture/root"}]},
    })).await;
    let parent = model.next().await;
    assert_eq!(parent.request["model"], "parent-model");
    let system_prefix = |request: &Value| -> Vec<Value> {
        request["input"]
            .as_array()
            .unwrap()
            .iter()
            .take_while(|item| item["role"] == "system")
            .cloned()
            .collect()
    };
    let original_system = system_prefix(&parent.request);
    let parent_prompt = original_system[0]["content"].as_str().unwrap();
    assert!(parent_prompt.contains("# Main agent"));
    assert!(!parent_prompt.contains("# Subagent"));
    // CF-22: the identity chapter closes the slot and names this exact agent.
    let parent_identity = original_system.last().unwrap()["content"].as_str().unwrap();
    assert!(parent_identity.starts_with("# Current identity\n"), "{parent_identity}");
    assert!(parent_identity.contains(&format!(r#"session "{session}" and agent "{MAIN}""#)),
        "{parent_identity}");
    let catalogue = tools(&parent.request);
    assert_eq!(catalogue.len(), 1);
    assert_eq!(catalogue[0]["name"], TOOL);
    let schema = &catalogue[0]["parameters"];
    let fields: Vec<_> = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    // BL-01 / TL-15: property order is the generation order, name before template.
    assert_eq!(
        fields,
        ["name", "template", "task_title", "task", "inherit_context", "model"]
    );
    // BL-01: the template is required; the agent name is optional (BL-30).
    assert_eq!(schema["required"], json!(["template", "task"]));
    assert_eq!(schema["properties"]["name"]["type"], "string");
    assert!(schema["properties"]["name"].get("pattern").is_none(), "a blank name is allowed and falls back to the label");
    assert_eq!(schema["properties"]["template"]["pattern"], "\\S");
    assert_eq!(schema["properties"]["inherit_context"]["default"], false);
    parent.dispatch(CALL, &arguments);

    let first = model.next().await;
    let second = model.next().await;
    let (parent, child) = if first.request["model"] == "parent-model" {
        (first, second)
    } else {
        (second, first)
    };
    let hash = Sha256::digest(format!("{session}\0{CALL}").as_bytes());
    let child_id = format!("c-{}", &format!("{hash:x}")[..12]);
    assert_eq!(system_prefix(&parent.request), original_system);
    let result = model_tool_result(&parent.request, CALL);
    assert_eq!(
        result.split_once('>').unwrap().1,
        format!(
            "{}</tool-result>",
            json!({"agent_id":child_id,"status":"dispatched"})
        )
    );
    assert!(!parent.request["input"].to_string().contains(CHILD_RESULT));
    assert_eq!(child.request["model"], "child-model");
    let child_system = &child.request["input"][0];
    assert_eq!(child_system["role"], "system");
    let child_prompt = child_system["content"].as_str().expect("child system prompt");
    assert!(child_prompt.contains("# Subagent"));
    assert!(!child_prompt.contains("# Main agent"));
    let child_input = child.request["input"].as_array().unwrap();
    let child_identity = child_input.iter().take_while(|item| item["role"] == "system")
        .last().unwrap()["content"].as_str().unwrap();
    assert!(child_identity.contains(&format!(r#"session "{session}" and agent "{child_id}""#)),
        "the child reads its own agent id: {child_identity}");
    assert!(tools(&child.request).is_empty());
    assert!(child.request["input"].to_string().contains(CHILD_TASK));
    assert!(child.request["input"].to_string().contains(PARENT_SEED));
    child.dispatch("forged-child", &arguments);
    let child = model.next().await;
    assert_eq!(child.request["model"], "child-model");
    assert!(model_tool_result(&child.request, "forged-child").contains("invalid_params"));
    child.finish(CHILD_RESULT);

    let returned = eventually("subagent result in the open parent's inbox", || {
        engine.returned(&session)
    })
    .await;
    assert_eq!(returned["title"], CHILD_TITLE);
    assert_eq!(returned["body"], CHILD_RESULT);
    assert_eq!(returned["wake"], 1);
    assert_eq!(returned["origin"], json!({"agent_id":child_id}));
    assert!(
        !engine
            .journal(&session, MAIN)
            .iter()
            .any(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result")
    );
    parent.finish("Parent continued without parking");
    let resumed = model.next().await;
    assert_eq!(resumed.request["model"], "parent-model");
    assert_eq!(system_prefix(&resumed.request), original_system);
    let wire = resumed.request["input"].to_string();
    assert!(
        wire.contains(CHILD_RESULT) && wire.contains("subagent_result") && wire.contains(&child_id)
    );
    resumed.finish("Parent saw the returned result");

    let parent = eventually("both parent terminal facts", || {
        let rows = engine.journal(&session, MAIN);
        (rows.iter().filter(|row| row.kind == "run.ended").count() == 2).then_some(rows)
    })
    .await;
    let dispatch = one(&parent, "tool.dispatched");
    let ended = one(&parent, "tool.ended");
    assert_eq!(dispatch.content["call_id"], CALL);
    assert_eq!(dispatch.content["arguments_source"], "model_call");
    let proposal = parent.iter().filter(|row| row.kind == "model.call")
        .filter_map(|row| row.content["message"]["tool_calls"].as_array())
        .flatten().find(|call| call["id"] == CALL).unwrap();
    assert_eq!(proposal["arguments"], arguments);
    assert_eq!(dispatch.content["child_agent_id"], child_id);
    assert_eq!(dispatch.content["allow_basis"]["source"], "readonly");
    assert_eq!(dispatch.delivery_digest.as_ref().map(String::len), Some(64));
    assert_eq!(ended.seq, dispatch.seq + 1);
    assert!(same_commit(&parent, dispatch, ended), "dispatch and its result share one commit");
    assert_eq!(
        ended.content["message"]["metadata"]["child_agent_id"],
        child_id
    );
    assert_eq!(ended.content["outcome"], "completed");
    assert_eq!(
        ended.content["message"]["content"],
        json!({"agent_id":child_id,"status":"dispatched"}).to_string()
    );
    assert!(!parent.iter().any(|row| row.kind == "wait.started"));
    let input = parent
        .iter()
        .find(|row| {
            row.kind == "input.received" && row.content["request_id"] == returned["request_id"]
        })
        .expect("ordinary intake of child result");
    assert_eq!(input.content["origin"], json!({"agent_id":child_id}));
    assert_eq!(input.content["kind"], "subagent_result");
    assert!(ended.seq < input.seq);

    let timeline = engine.post("/sessions/timeline/read", json!({"session_id": session})).await;
    let card = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["request_id"] == returned["request_id"])
        .expect("consumed result appears in the session timeline");
    assert_eq!(card["kind"], "inbox.message");
    assert_eq!(card["message_kind"], "subagent_result");
    assert_eq!(card["origin"], json!({"agent_id":child_id}));
    assert_eq!(card["title"], CHILD_TITLE);
    // SA-04: the card carries the delivered answer as sent — the same text the parent model
    // read above. A delivery is not model output on the parent's timeline, so no agent's
    // redaction list is applied to it.
    assert_eq!(card["content"], CHILD_RESULT);

    let child = engine.journal(&session, &child_id);
    let created = one(&child, "session.created");
    assert_eq!(
        created.key.as_deref(),
        Some(format!("d-{session}-{MAIN}-{}-create_subagent", dispatch.seq).as_str())
    );
    assert_eq!(created.content["parent_agent_id"], MAIN);
    assert_eq!(created.content["parent_call_id"], CALL);
    assert_eq!(created.content["name"], "explore");
    assert_eq!(
        created.content["metadata"],
        json!({"permission_policy":"custom","permission_fragment":permission})
    );
    assert_eq!(
        created.content["workspaces"],
        json!({"current_workspace_id":"work","list":[{"id":"work","cwd":"/fixture/root"}]})
    );
    let started = one(&child, "run.started");
    let inputs: Vec<_> = child.iter().filter(|row| row.kind == "input.received").collect();
    let [task, baseline] = inputs.as_slice() else {
        panic!("expected the original child task followed by its environment baseline");
    };
    assert_eq!(task.content["kind"], "user_message");
    assert_eq!(baseline.content["source"], "environment");
    assert_eq!(baseline.content["kind"], "system_notice");
    let first_step = child.iter().find(|row| row.kind == "step.started").unwrap();
    assert!(task.seq < baseline.seq && baseline.seq < first_step.seq);
    assert_eq!(started.content["title"], CHILD_TITLE);
    assert_eq!(task.content["origin"], json!({"agent_id":MAIN}));
    assert_eq!(task.content["config"]["model"]["id"], "fixed-child-id");
    let derived = &task.content["config"]["permission"];
    assert_eq!(derived["preset"], "readonly_deny");
    assert_eq!(derived["name"], "Review mode");
    assert_eq!(derived["presence"], "attended");
    assert_eq!(
        derived["paths"],
        json!({"write":{"allow":["{tmp}"],"deny":["{workspace}/read-only"]},"read":{"deny":["{workspace}/private"]}})
    );
    let finished = one(&child, "run.ended");
    assert_eq!(finished.content["outcome"], "completed");
    assert_eq!(
        returned["request_id"],
        format!("d-{session}-{child_id}-{}-return_result", finished.seq)
    );
    assert!(!child.iter().any(|row| row.kind == "tool.dispatched"));
    let children: i64 = engine
        .db
        .query_row(
            "SELECT count(*) FROM view_agent WHERE session_id=?1 AND parent_agent_id=?2",
            params![session, MAIN],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(children, 1);
    assert!(engine.returned(&session).is_none());

    let archive = json!({"session_id": session, "request_id": "archive-dispatched"});
    let mut targeted_archive = archive.clone();
    targeted_archive["agent_id"] = json!(child_id);
    let (status, rejection) = engine.post_response("/sessions/archive", targeted_archive).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(rejection["error"]["code"], "INVALID_ARGUMENT");
    assert_eq!(engine.post("/sessions/archive", archive).await,
        json!({"session_id": session, "request_id": "archive-dispatched", "status": "archived"}));
    let archived_agents: i64 = engine.db.query_row(
        "SELECT count(*) FROM archive_block
         WHERE session_id = ?1 AND agent_id IN (?2, ?3) AND payload IS NOT NULL",
        params![session, MAIN, child_id],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(archived_agents, 2);

    let restore = json!({"session_id": session, "request_id": "restore-dispatched"});
    let mut targeted_restore = restore.clone();
    targeted_restore["agent_id"] = json!(child_id);
    let (status, rejection) = engine.post_response("/sessions/restore", targeted_restore).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(rejection["error"]["code"], "INVALID_ARGUMENT");
    assert_eq!(engine.post("/sessions/restore", restore).await,
        json!({"session_id": session, "request_id": "restore-dispatched", "status": "restored"}));
    let opening = engine.post("/sessions/timeline/read", json!({"session_id": session})).await;
    assert_eq!(opening["snapshot"]["main_agent_id"], MAIN);
    let children = opening["snapshot"]["subagents"].as_array().unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0]["agent_id"], child_id);
    engine.stop().await;
}

// @scenario subagent-contract@31db12d98c944cf7
// @scenario list-subagents-committed-directory@b95852b368679400
// @scenario orchestration-tools@fccd9826318ac5ed
// @scenario orchestration-role-isolation@2b38f330a08ab988
// @proves BL-18 BL-19 BL-23 BL-27 BL-28
#[tokio::test]
async fn lists_dispatched_and_completed_children_from_committed_state() {
    const LIST: &str = "ListSubagents";
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let probe = Connection::open_with_flags(
        engine._dir.path().join("dispatch.db"), OpenFlags::SQLITE_OPEN_READ_WRITE,
    ).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    probe.execute_batch(
        "CREATE TRIGGER fixture_hold_creation BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='create_subagent' BEGIN SELECT RAISE(ABORT, 'hold creation'); END;",
    ).unwrap();
    let session = engine.submit_first_message("child-directory", json!({
        "agent":{"model_policy":{"model_id":"directory-parent"},"tools":[TOOL,LIST]},
        "models":[model.model("directory-parent", "directory-parent"),model.model("directory-child", "directory-child")],
        "permission":{"preset":"workspace_default"},
        "subagents":[{"name":"explore","label":"Explorer","description":"Independent synthetic task",
                      "model_policy":{"model_id":"directory-child"},"tools":[LIST]}],
    })).await;
    let parent = model.next().await;
    let list = tools(&parent.request).iter().find(|tool| tool["name"] == LIST).expect("model-facing ListSubagents");
    assert_eq!(list["parameters"]["properties"]["cursor"]["minLength"], 1);
    parent.dispatch(CALL, &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}));
    model.next().await.raw_tool("list-malformed", LIST, "{");
    let parent = model.next().await;
    assert!(model_tool_result(&parent.request, "list-malformed").contains("not dispatched"));
    let facts = engine.journal(&session, MAIN);
    assert!(facts.iter().any(|row| row.kind == "tool.ended"
        && row.content["call_id"] == "list-malformed" && row.content["outcome"] == "failed"
        && row.content["message"]["outcome"] == "invalid_params"));
    assert!(!facts.iter().any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == "list-malformed"));
    parent.tool("list-dispatched", LIST, &json!({}));
    let parent = model.next().await;
    let listed = |turn: &Turn, call| {
        let output = model_tool_result(&turn.request, call);
        serde_json::from_str::<Value>(output.strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body)).unwrap()
            .strip_suffix("</tool-result>").unwrap()).unwrap()
    };
    let dispatched = listed(&parent, "list-dispatched");
    assert_eq!(dispatched["total"], 1);
    assert_eq!(dispatched["has_more"], false);
    assert_eq!(dispatched["next_cursor"], Value::Null);
    let entry = &dispatched["agents"][0];
    let digest = Sha256::digest(format!("{session}\0{CALL}").as_bytes());
    let child_id = format!("c-{}", &format!("{digest:x}")[..12]);
    assert_eq!(entry["agent_id"], child_id);
    assert_eq!(entry["parent_call_id"], CALL);
    assert_eq!(entry["label"], "Explorer");
    assert_eq!(entry["state"], "dispatched");
    assert_eq!(entry["last_title"], CHILD_TITLE);
    assert_eq!(entry["latest_work"], Value::Null);
    assert!(engine.journal(&session, &child_id).is_empty());

    probe.execute_batch("DROP TRIGGER fixture_hold_creation;").unwrap();
    let child = model.next().await;
    assert_eq!(child.request["model"], "directory-child");
    assert!(!tools(&child.request).iter().any(|tool| tool["name"] == LIST));
    child.finish("Visible work\ntoken=synthetic-unpublished");
    eventually("completed child", || {
        engine.journal(&session, &child_id).iter().any(|row| row.kind == "run.ended").then_some(())
    }).await;
    parent.tool("list-completed", LIST, &json!({}));
    let parent = model.next().await;
    let completed = listed(&parent, "list-completed");
    let entry = &completed["agents"][0];
    assert_eq!(entry["agent_id"], child_id);
    assert_eq!(entry["state"], "idle");
    assert_eq!(entry["last_outcome"], "completed");
    let work = &entry["latest_work"];
    assert_eq!(work["kind"], "model.call.content");
    assert!(work["summary"].as_str().unwrap().contains("Visible work"));
    assert!(!work.to_string().contains("synthetic-unpublished"));
    let child_rows = engine.journal(&session, &child_id);
    assert_eq!(work["last_seq"], one(&child_rows, "model.call").seq);

    probe.execute_batch(
        "CREATE TRIGGER fixture_revoke_directory AFTER INSERT ON journal
         WHEN NEW.type='tool.dispatched' AND NEW.call_id='list-revoked-after-dispatch'
         BEGIN UPDATE products SET product_key_version=product_key_version+1
           WHERE id='fixture-dispatch'; END;",
    ).unwrap();
    parent.tool("list-revoked-after-dispatch", LIST, &json!({}));
    let parent = model.next().await;
    let revoked = listed(&parent, "list-revoked-after-dispatch");
    assert_eq!(revoked["code"], "agent_not_found");
    assert!(revoked.get("agents").is_none());
    parent.tool("list-revoked-before-dispatch", LIST, &json!({}));
    let parent = model.next().await;
    assert!(model_tool_result(&parent.request, "list-revoked-before-dispatch")
        .contains("configuration authorization is no longer current"));
    let facts = engine.journal(&session, MAIN);
    assert!(facts.iter().any(|row| row.kind == "tool.dispatched"
        && row.content["call_id"] == "list-revoked-after-dispatch"));
    assert!(!facts.iter().any(|row| row.kind == "tool.dispatched"
        && row.content["call_id"] == "list-revoked-before-dispatch"));
    parent.finish("Directory checked");
    eventually("parent consumed the child result", || {
        engine.journal(&session, MAIN).iter().any(|row| row.kind == "input.received"
            && row.content["kind"] == "subagent_result").then_some(())
    }).await;
    engine.stop().await;
}

// @scenario subagent-contract@31db12d98c944cf7
// @scenario subagent-progress-facts@d35933cec90b2b26
// @proves BL-23 BL-27
// @scenario subagent-observation-boundaries@5ec92d735777397e
// @scenario subagent-observation-history@94df37e52ffd51f5
// @scenario subagent-definition-identity@274e85ff9d15cc36
#[tokio::test]
async fn list_subagents_paginates_by_identity_and_binds_the_cursor_to_its_session() {
    const LIST: &str = "ListSubagents";
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let probe = Connection::open_with_flags(
        engine._dir.path().join("dispatch.db"), OpenFlags::SQLITE_OPEN_READ_WRITE,
    ).unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    probe.execute_batch(
        "CREATE TRIGGER fixture_hold_creation BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='create_subagent' BEGIN SELECT RAISE(ABORT, 'hold creation'); END;",
    ).unwrap();
    let session = engine.submit_first_message("directory-page-owner", json!({
        "agent":{"model_policy":{"model_id":"page-owner"},"tools":[TOOL,LIST]},
        "models":[model.model("page-owner", "page-owner"),model.model("page-child", "page-child")],
        "permission":{"preset":"workspace_default"},
        "subagents":[{"name":"explore","description":"Synthetic pagination task",
                      "model_policy":{"model_id":"page-child"},"tools":[LIST]}],
    })).await;
    let mut parent = model.next().await;
    // SA-03 / BL-03: a template outside the definition list is refused before
    // dispatch, with no child row and no delivery.
    let before: i64 = engine.db.query_row(
        "SELECT count(*) FROM view_agent WHERE session_id=?1 AND parent_agent_id=?2",
        params![session, MAIN], |row| row.get(0),
    ).unwrap();
    assert_eq!(before, 0);
    parent.dispatch("unknown-template", &json!({"template":"ghost","task":"Read nothing"}));
    parent = model.next().await;
    let refused = model_tool_result(&parent.request, "unknown-template");
    assert!(refused.contains("template_not_found"), "{refused}");
    assert!(!refused.contains("name_not_found"), "{refused}");
    let after: i64 = engine.db.query_row(
        "SELECT count(*) FROM view_agent WHERE session_id=?1 AND parent_agent_id=?2",
        params![session, MAIN], |row| row.get(0),
    ).unwrap();
    assert_eq!(after, 0, "a refused template creates no child");
    let mut expected = Vec::new();
    for i in 0..11 {
        let call = format!("page-dispatch-{i}");
        parent.dispatch(&call, &json!({"template":"explore","task_title":format!("Task {i}"),"task":CHILD_TASK}));
        let digest = Sha256::digest(format!("{session}\0{call}").as_bytes());
        expected.push(format!("c-{}", &format!("{digest:x}")[..12]));
        parent = model.next().await;
    }
    expected.sort_unstable();
    parent.tool("first-page", LIST, &json!({}));
    let parent = model.next().await;
    let listed = |turn: &Turn, call| {
        let output = model_tool_result(&turn.request, call);
        serde_json::from_str::<Value>(output.strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>').map(|(_, body)| body)).unwrap()
            .strip_suffix("</tool-result>").unwrap()).unwrap()
    };
    let first = listed(&parent, "first-page");
    let first_rows = first["agents"].as_array().unwrap();
    assert_eq!(first["total"], 11);
    assert_eq!(first["has_more"], true);
    assert_eq!(first["truncated"], true);
    assert!(first_rows.iter().map(|row| row["agent_id"].as_str().unwrap())
        .eq(expected.iter().take(10).map(String::as_str)));
    assert!(first_rows.iter().all(|row| row["state"] == "dispatched"));
    let cursor = first["next_cursor"].as_str().unwrap();

    let last = expected.last().unwrap();
    probe.execute_batch(&format!(
        "DROP TRIGGER fixture_hold_creation;
         CREATE TRIGGER fixture_hold_creation BEFORE UPDATE OF claim_token ON delivery_outbox
         WHEN OLD.kind='create_subagent' AND OLD.target_agent<>'{last}'
         BEGIN SELECT RAISE(ABORT, 'hold creation'); END;"
    )).unwrap();
    let child = model.next().await;
    assert_eq!(child.request["model"], "page-child");
    assert!(!tools(&child.request).iter().any(|tool| tool["name"] == LIST));
    child.tool("child-forged-list", LIST, &json!({}));
    let child = model.next().await;
    let rejected = model_tool_result(&child.request, "child-forged-list");
    assert!(rejected.contains("invalid_params"), "{rejected}");
    assert!(!rejected.contains("next_cursor"));
    let other_session = engine.submit_first_message("directory-page-other", json!({
        "agent":{"model_policy":{"model_id":"page-other"},"tools":[LIST]},
        "models":[model.model("page-other", "page-other")],
        "permission":{"preset":"workspace_default"},
    })).await;
    assert_ne!(session, other_session);
    let other = model.next().await;
    other.tool("cross-session", LIST, &json!({"cursor":cursor}));
    let other = model.next().await;
    let rejected = model_tool_result(&other.request, "cross-session");
    assert!(rejected.contains("invalid_params"), "{rejected}");
    assert!(!rejected.contains(last));
    other.finish("Rejected");

    parent.tool("second-page", LIST, &json!({"cursor":cursor}));
    let parent = model.next().await;
    let second = listed(&parent, "second-page");
    assert_eq!(second["total"], 11);
    assert_eq!(second["has_more"], false);
    assert_eq!(second["next_cursor"], Value::Null);
    assert_eq!(second["agents"].as_array().unwrap().len(), 1);
    let row = &second["agents"][0];
    assert_eq!(&row["agent_id"], last);
    assert_eq!(row["state"], "running");
    let work = &row["latest_work"];
    assert_eq!(work["kind"], "tool.ended");
    assert_eq!(work["item_id"], "tool:child-forged-list");
    assert!(work["summary"].as_str().unwrap().starts_with(LIST));
    assert!(!work.to_string().contains("Only the main agent"));
    let journal = engine.journal(&session, last);
    let ended = one(&journal, "tool.ended");
    assert_eq!(work["last_seq"], ended.seq);
    let recorded_at: f64 = engine.db.query_row(
        "SELECT occurred_at FROM journal WHERE session_id=? AND agent_id=? AND seq=?",
        params![session, last, ended.seq], |row| row.get(0),
    ).unwrap();
    assert_eq!(work["occurred_at"], recorded_at);
    child.finish("Child settled");
    parent.finish("Directory checked");
    engine.stop().await;
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @scenario subagent-contract@31db12d98c944cf7
// @scenario stop-idempotent@696060d540b814ce
// @scenario subagent-lifecycle@a8ea2d7d6817634d
// @scenario inbox-delivery-origin@0cb9bf2cfe6234c6
// @scenario compaction-stop-ownership@3b5f5bc759d53119
// @proves SA-04 SK-05 S-05
#[tokio::test]
async fn stopping_a_child_returns_one_result_to_its_parent() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let session = engine
        .submit_first_message(
            "ordinary-stop-child",
            json!({
                "agent":{"model_policy":{"model_id":"ordinary-parent-id"},"tools":[TOOL]},
                "models":[model.model("ordinary-parent-id", "ordinary-parent"),model.model("ordinary-child-id", "ordinary-child")],
                "permission":{"preset":"workspace_default"},
                "subagents":[{"name":"explore", "description":"Run a synthetic Stop fixture",
                              "model_policy":{"model_id":"ordinary-child-id"}}],
            }),
        )
        .await;
    model.next().await.dispatch(
        CALL,
        &json!({"template":"explore", "task_title":CHILD_TITLE, "task":CHILD_TASK}),
    );
    let first = model.next().await;
    let second = model.next().await;
    let (parent, mut child) = if first.request["model"] == "ordinary-parent" {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(child.request["model"], "ordinary-child");
    let digest = Sha256::digest(format!("{session}\0{CALL}").as_bytes());
    let child_id = format!("c-{}", &format!("{digest:x}")[..12]);
    let original_parent = LiveRun::read(&engine.db, &session, MAIN);
    let (status, error) = engine.post_response(
        "/v1/sessions/stop",
        json!({"session_id":session, "agent_id":child_id}),
    ).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"], "NOT_FOUND");
    let accepted = (StatusCode::OK, json!({"status":"stopping", "agent_id":child_id}));
    assert_eq!(engine.stop_subagent(&session, &child_id).await, accepted);
    let returned = eventually("stopped child result in the parent's inbox", || engine.returned(&session)).await;
    assert_eq!(engine.stop_subagent(&session, &child_id).await, accepted);
    eventually("stop retry consumed", || {
        queued_stops(&engine.db, &session).is_empty().then_some(())
    }).await;
    let child_rows = engine.journal(&session, &child_id);
    let terminal = one(&child_rows, "run.ended");
    assert_eq!(terminal.content["stop_reason"]["kind"], "user_stopped");
    let result_count: i64 = engine.db.query_row(
        "SELECT count(*) FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='subagent_result'",
        params![session, MAIN], |row| row.get(0),
    ).unwrap();
    assert_eq!(result_count, 1);
    timeout(BUDGET, child.reply.closed()).await.expect("stop cancels the child model request");
    assert_eq!(returned["request_id"], format!("d-{session}-{child_id}-{}-return_result", terminal.seq));
    assert_eq!(returned["origin"], json!({"agent_id":child_id}));
    assert_eq!(returned["title"], format!("{CHILD_TITLE} (stopped)"));
    original_parent.assert_unchanged(&engine.db, &session, MAIN);
    parent.finish("Parent continued independently");
    let after_return = model.next().await;
    assert_eq!(after_return.request["model"], "ordinary-parent");
    assert!(after_return.request["input"].to_string().contains("(stopped)"));
    after_return.finish("Parent read the ordinary Stop result");
    eventually("both parent terminals after ordinary Stop", || {
        let rows = engine.journal(&session, MAIN);
        (rows.iter().filter(|row| row.kind == "run.ended" && row.content["outcome"] == "completed").count() == 2)
            .then_some(())
    }).await;
    engine.stop().await;
}

// Both gates belong to this test's disposable database. They defer only the
// specified transition so the real HTTP writer and delivery worker stay active.
const HOLD_STOP_PUMP: &str = "CREATE TRIGGER fixture_hold_stop_pump
    BEFORE UPDATE OF claim_token ON delivery_outbox WHEN OLD.kind = 'stop_subagent'
    BEGIN SELECT RAISE(ABORT, 'fixture holds stop delivery claim'); END;";
const RELEASE_STOP_PUMP: &str = "DROP TRIGGER fixture_hold_stop_pump;";
const HOLD_CHILD_START: &str = "CREATE TRIGGER fixture_hold_child_start BEFORE INSERT ON lease
    WHEN EXISTS (SELECT 1 FROM view_agent
                 WHERE session_id=NEW.session_id AND agent_id=NEW.agent_id
                   AND parent_agent_id IS NOT NULL AND status='idle')
    BEGIN SELECT RAISE(ABORT, 'fixture holds child start'); END;";
const RELEASE_CHILD_START: &str = "DROP TRIGGER fixture_hold_child_start;";
const FOLLOW_UP: &str = "Follow-up task for the same child";

struct LiveRun {
    id: String,
    lease: String,
    journal_seq: i64,
}

impl LiveRun {
    fn read(db: &Connection, session: &str, agent: &str) -> Self {
        db.query_row(
            "SELECT a.run_id, l.token, (SELECT max(seq) FROM journal WHERE session_id=?1 AND agent_id=?2)
             FROM view_agent a JOIN lease l USING (session_id, agent_id)
             WHERE a.session_id=?1 AND a.agent_id=?2 AND a.status='running'
               AND l.expires_at > unixepoch('subsec')",
            [session, agent],
            |row| Ok(Self { id: row.get(0)?, lease: row.get(1)?, journal_seq: row.get(2)? }),
        ).expect("the model request still belongs to a running agent with a valid lease")
    }

    fn assert_unchanged(&self, db: &Connection, session: &str, agent: &str) {
        let current = Self::read(db, session, agent);
        assert_eq!(self.id, current.id);
        assert_eq!(self.journal_seq, current.journal_seq);
        assert!(
            self.lease == current.lease,
            "the original execution lease was replaced"
        );
    }
}

fn queued_stops(db: &Connection, session: &str) -> Vec<(String, String, String, Value)> {
    db.prepare_cached(
        "SELECT delivery_id, source_agent, target_agent, content FROM delivery_outbox
         WHERE session_id=?1 AND kind='stop_subagent' ORDER BY recorded_seq",
    )
    .unwrap()
    .query_map([session], |row| {
        let content: String = row.get(3)?;
        Ok((
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            serde_json::from_str(&content).unwrap(),
        ))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @scenario stop-one-subagent@34eb4a5ba1d6c208
// @scenario subagent-lifecycle@a8ea2d7d6817634d
// @scenario stop-status-views@79f190028629a6e0
// @scenario subagent-final-followup-runs@860d51782f83937f
// @scenario subagent-stop-initiator@3edf1db614717728
#[tokio::test]
async fn product_stop_is_queued_fenced_and_applied_to_the_selected_child_run() {
    let engine = Engine::start().await;
    let mut model = Responses::start().await;
    let mut probe = Connection::open_with_flags(
        engine._dir.path().join("dispatch.db"),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )
    .unwrap();
    probe.busy_timeout(Duration::from_secs(2)).unwrap();
    probe.execute_batch(HOLD_CHILD_START).unwrap();
    probe.execute_batch(HOLD_STOP_PUMP).unwrap();

    let session = engine
        .submit_first_message(
            "stop-one-child",
            json!({
                "agent":{"model_policy":{"model_id":"stop-parent-id"},"tools":[TOOL]},
                "models":[model.model("stop-parent-id", "stop-parent"),model.model("stop-child-id", "stop-child")],
                "permission":{"preset":"workspace_default"},
                "subagents": [{"name":"explore", "description":"Run a synthetic stop fixture",
                               "model_policy":{"model_id":"stop-child-id"}}],
            }),
        )
        .await;
    model.next().await.dispatch(
        CALL,
        &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}),
    );
    let parent = model.next().await;
    assert_eq!(parent.request["model"], "stop-parent");
    let hash = Sha256::digest(format!("{session}\0{CALL}").as_bytes());
    let child_id = format!("c-{}", &format!("{hash:x}")[..12]);
    let result = model_tool_result(&parent.request, CALL);
    assert!(result.contains(&child_id));
    eventually("child created with an unread task and no Run", || {
        let ready = engine.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM view_agent a JOIN inbox i USING (session_id, agent_id)
             WHERE a.session_id=?1 AND a.agent_id=?2 AND a.creation_state='created'
               AND a.status='idle' AND a.run_id IS NULL AND i.kind='user_message')",
            [&session, &child_id], |row| row.get::<_, bool>(0),
        ).unwrap();
        ready.then_some(())
    })
    .await;

    let accepted = (
        StatusCode::OK,
        json!({"status":"stopping", "agent_id":child_id}),
    );
    let (status, error) = engine.stop_subagent(&session, MAIN).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"], "NOT_A_SUBAGENT");
    let (status, error) = engine.stop_subagent(&session, "missing-child").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"], "AGENT_NOT_FOUND");
    assert!(queued_stops(&engine.db, &session).is_empty());

    // Admit a stop before the first child Run, then start that Run while the
    // stop is still in the outbox. Its captured null Run must stay a no-op.
    assert_eq!(engine.stop_subagent(&session, &child_id).await, accepted);
    {
        let tx = probe
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let stops = queued_stops(&tx, &session);
        let [(_, source, target, declaration)] = stops.as_slice() else {
            panic!("expected one durable idle stop")
        };
        assert_eq!(source, MAIN);
        assert_eq!(target, &child_id);
        assert_eq!(declaration["data"]["stopped_by"], "user");
        assert_eq!(declaration["data"].get("run_id"), Some(&Value::Null));
        tx.execute_batch(RELEASE_CHILD_START).unwrap();
        tx.commit().unwrap();
    }
    let mut child = model.next().await;
    assert_eq!(child.request["model"], "stop-child");
    assert!(child.request["input"].to_string().contains(CHILD_TASK));
    let original_child = LiveRun::read(&engine.db, &session, &child_id);
    let original_parent = LiveRun::read(&engine.db, &session, MAIN);
    probe.execute_batch(RELEASE_STOP_PUMP).unwrap();
    eventually("idle stop applied", || {
        queued_stops(&engine.db, &session).is_empty().then_some(())
    })
    .await;
    original_child.assert_unchanged(&engine.db, &session, &child_id);
    assert!(
        !engine
            .journal(&session, &child_id)
            .iter()
            .any(|row| row.kind == "run.ended")
    );

    const PREFIX: &str = "The child started this answer…";
    let opening = engine
        .post(
            "/sessions/timeline/read",
            json!({"session_id":session,"agent_id":child_id}),
        )
        .await;
    assert_eq!(opening["snapshot"]["agent_id"], child_id);
    let mut stream = engine.client.post(format!("{}/sessions/updates/subscribe", engine.url))
        .bearer_auth(&engine.token)
        .json(&json!({
            "session_id":session,"agent_id":child_id,
            "observation_cursor":opening["observation_cursor"],
        }))
        .send().await.unwrap().error_for_status().unwrap();
    child.text_prefix(PREFIX);
    timeout(BUDGET, async {
        let mut observed = Vec::new();
        while let Some(chunk) = stream.chunk().await.unwrap() {
            observed.extend_from_slice(&chunk);
            if observed.windows(PREFIX.len()).any(|window| window == PREFIX.as_bytes()) {
                return;
            }
        }
        panic!("child observation ended before the model prefix was visible");
    }).await.expect("child model prefix must be visible before Stop");

    probe.execute_batch(HOLD_STOP_PUMP).unwrap();
    assert_eq!(engine.stop_subagent(&session, &child_id).await, accepted);
    assert_eq!(engine.stop_subagent(&session, &child_id).await, accepted);
    let stop_id = {
        let tx = probe
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let stops = queued_stops(&tx, &session);
        let [(id, source, target, declaration)] = stops.as_slice() else {
            panic!("expected one durable stop for the active Run")
        };
        assert_eq!(source, MAIN);
        assert_eq!(target, &child_id);
        assert_eq!(declaration["data"]["stopped_by"], "user");
        assert_eq!(declaration["data"]["run_id"], original_child.id);
        assert_eq!(declaration["data"]["hint_run_id"], original_child.id);
        original_child.assert_unchanged(&tx, &session, &child_id);
        original_parent.assert_unchanged(&tx, &session, MAIN);
        tx.execute_batch(
            "CREATE TRIGGER fixture_hold_stop_effect BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'stop_subagent'
             BEGIN SELECT RAISE(ABORT, 'fixture holds stop delivery effect'); END;",
        ).unwrap();
        tx.execute_batch(RELEASE_STOP_PUMP).unwrap();
        tx.commit().unwrap();
        id.clone()
    };

    timeout(BUDGET, child.reply.closed())
        .await
        .expect("the durable delivery hint cancels the model before the stop can commit");
    original_child.assert_unchanged(&engine.db, &session, &child_id);
    assert!(!engine.journal(&session, &child_id).iter().any(|row| row.kind == "run.ended"));
    probe.execute_batch("DROP TRIGGER fixture_hold_stop_effect;").unwrap();

    let stopped = eventually("child terminal and lease release", || {
        let row = engine.db.query_row(
            "SELECT j.run_id, j.content, j.source_key FROM journal j JOIN view_agent a USING (session_id, agent_id)
             WHERE j.session_id=?1 AND j.agent_id=?2 AND j.type='run.ended' AND a.status='idle'
               AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.session_id=?1 AND l.agent_id=?2)",
            [&session, &child_id], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)),
        ).optional().unwrap();
        row
    }).await;
    let (run, body, source) = stopped;
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(run, original_child.id);
    assert_eq!(source, stop_id);
    assert_eq!(body["outcome"], "interrupted");
    assert_eq!(
        body["stop_reason"],
        json!({"kind":"user_stopped", "text":"The run was stopped by the user."})
    );
    assert_eq!(body["message"]["kind"], "run_interrupted");
    assert_eq!(body["message"]["by"], "user");
    let child_rows = engine.journal(&session, &child_id);
    let partial = one(&child_rows, "model.call");
    assert_eq!(partial.content["outcome"], "interrupted");
    assert_eq!(partial.content["stopped_by"], "user");
    assert_eq!(partial.content["message"]["content"], PREFIX);
    assert_eq!(partial.content["message"]["tool_calls"], json!([]));
    drop(stream);
    original_parent.assert_unchanged(&engine.db, &session, MAIN);
    let returned = eventually("stopped child's return in the parent's inbox", || {
        engine.returned(&session)
    })
    .await;
    assert_eq!(returned["origin"], json!({"agent_id":child_id}));
    assert_eq!(returned["title"], format!("{CHILD_TITLE} (stopped)"));
    assert_eq!(returned["body"], "");

    // The model-facing resume tool is outside this fixture's scope. Set up one
    // accepted resume in the isolated outbox; the real pump admits its input.
    let follow_up = ToolDeliveryAction::Resume(ChildResume {
        child_agent_id: child_id.clone(),
        title: FOLLOW_UP.into(),
        body: FOLLOW_UP.into(),
        permission: ChildPermission::Inherit,
        update: ChildConfigUpdate {
            changed: Default::default(),
            removed: Vec::new(),
            workspace_fallback: None,
        },
    });
    {
        let tx = probe
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute_batch(HOLD_STOP_PUMP).unwrap();
        tx.execute_batch(HOLD_CHILD_START).unwrap();
        assert_eq!(tx.execute(
            "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind,
                   content, source_principal, recorded_at, next_attempt_at, product_id)
             SELECT 'fixture-child-resume', session_id, agent_id, ?2, 'resume', ?3, source_principal,
                    unixepoch('subsec'), unixepoch('subsec'), product_id FROM view_agent
             WHERE session_id=?1 AND agent_id=?4",
            params![session, child_id, serde_json::to_string(&follow_up).unwrap(), MAIN],
        ).unwrap(), 1);
        tx.commit().unwrap();
    }
    assert_eq!(engine.stop_subagent(&session, &child_id).await, accepted);
    {
        let tx = probe
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let replay = queued_stops(&tx, &session);
        let [(id, _, _, declaration)] = replay.as_slice() else {
            panic!("expected one replay of the original stop")
        };
        assert_eq!(id, &stop_id);
        assert_eq!(declaration["data"]["run_id"], original_child.id);
        tx.execute_batch(RELEASE_CHILD_START).unwrap();
        tx.commit().unwrap();
    }
    let next_child = model.next().await;
    assert_eq!(next_child.request["model"], "stop-child");
    assert!(next_child.request["input"].to_string().contains(FOLLOW_UP));
    let successor = LiveRun::read(&engine.db, &session, &child_id);
    assert_ne!(successor.id, original_child.id);
    probe.execute_batch(RELEASE_STOP_PUMP).unwrap();
    eventually("replayed stop retired during the successor Run", || {
        queued_stops(&engine.db, &session).is_empty().then_some(())
    })
    .await;
    successor.assert_unchanged(&engine.db, &session, &child_id);
    assert_eq!(
        one(&engine.journal(&session, &child_id), "run.ended").content,
        body
    );
    next_child.finish("The successor completed");
    eventually("successor terminal", || {
        let completed = engine.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM journal WHERE session_id=?1 AND agent_id=?2 AND run_id=?3
                 AND type='run.ended' AND content ->> '$.outcome'='completed')",
            params![session, child_id, successor.id], |row| row.get::<_, bool>(0),
        ).unwrap();
        completed.then_some(())
    })
    .await;

    eventually("both child returns queued for the parent", || {
        let count = engine.db.query_row(
            "SELECT count(*) FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='subagent_result'",
            params![session, MAIN], |row| row.get::<_, i64>(0),
        ).unwrap();
        (count == 2).then_some(())
    }).await;
    original_parent.assert_unchanged(&engine.db, &session, MAIN);
    parent.finish("The parent completed independently");
    let after_return = model.next().await;
    assert_eq!(after_return.request["model"], "stop-parent");
    let input = after_return.request["input"].to_string();
    assert!(input.contains("(stopped)"));
    assert!(input.contains("The successor completed"));
    after_return.finish("The parent read both child outcomes");
    eventually("both parent Runs completed", || {
        let completed = engine
            .db
            .query_row(
                "SELECT count(*), count(CASE WHEN run_id=?3 THEN 1 END) FROM journal
             WHERE session_id=?1 AND agent_id=?2 AND type='run.ended'
               AND content ->> '$.outcome'='completed'",
                params![session, MAIN, original_parent.id],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .unwrap();
        (completed == (2, 1)).then_some(())
    })
    .await;
    engine.stop().await;
}

mod send_parent {
    use super::*;

    const SEND: &str = "SendParentMessage";
    const REPORT: &str = "send-report";
    const FORGED: &str = "send-forged-wake";

    // @proves BL-15 BL-16 BL-17 TL-15
    #[tokio::test]
    async fn sends_parent_progress_without_replacing_the_final_result() {
        let engine = Engine::start().await;
        let mut model = Responses::start().await;
        let session = engine.submit_first_message("parent-progress", json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL,SEND]},
            "models":[model.model("parent","parent"),model.model("child","child")],
            "subagents":[{"name":"explore","description":"Report progress","model_policy":{"model_id":"child"},"tools":["WaitMailbox",SEND]}],
            "permission":{"preset":"workspace_default","rules":[
                {"tools":SEND,"agents":"main","decision":"deny"},
            ]},
        })).await;
        let report = json!({"title":CHILD_TITLE,"body":CHILD_RESULT});
        let parent = model.next().await;
        assert!(!tools(&parent.request).iter().any(|tool| tool["name"] == SEND));
        parent.tool("main-forged-send", SEND, &report);
        let parent = model.next().await;
        assert_invalid(&engine, &session, MAIN, "main-forged-send");
        parent.dispatch(CALL, &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}));
        let first = model.next().await;
        let second = model.next().await;
        let (parent, child) = if first.request["model"] == "parent" {
            (first, second)
        } else {
            (second, first)
        };
        let child_id = anywhere_engine_store::store::child_agent_id_for(&session, CALL).unwrap();
        let declared = tools(&child.request);
        assert_eq!(declared.len(), 2);
        assert!(declared.iter().any(|tool| tool["name"] == "WaitMailbox"));
        let declaration = declared.iter().find(|tool| tool["name"] == SEND)
            .expect("child model must receive SendParentMessage");
        let schema = &declaration["parameters"];
        let properties: Vec<_> = schema["properties"].as_object().unwrap().keys().map(String::as_str).collect();
        // BL-15: the tool has no wake argument; whether to wake is not the model's call.
        assert_eq!(properties, ["title", "body"]);
        assert_eq!(schema["required"], json!(["title","body"]));

        child.tool("blank-title", SEND, &json!({"title":" \t","body":"a report"}));
        let child = model.next().await;
        assert_invalid(&engine, &session, &child_id, "blank-title");
        child.tool("missing-body", SEND, &json!({"title":"Report"}));
        let child = model.next().await;
        assert_invalid(&engine, &session, &child_id, "missing-body");
        child.tool(FORGED, SEND, &json!({"title":"Forged","body":"the model may not declare wake","wake":false}));
        let child = model.next().await;
        assert_invalid(&engine, &session, &child_id, FORGED);
        let queued: i64 = engine.db.query_row(
            "SELECT count(*) FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='subagent_message'",
            [&session, MAIN], |row| row.get(0),
        ).unwrap();
        assert_eq!(queued, 0, "a refused call writes no delivery (BL-17)");
        child.tool(REPORT, SEND, &report);
        let child = model.next().await;
        assert_eq!(model_tool_result(&child.request, REPORT).split_once('>').unwrap().1, r#"{"status":"sent"}</tool-result>"#);
        assert_report_commit(&engine, &session, &child_id, REPORT);

        // SA-13: the producer sets the wake flag; the model declared nothing.
        let reports = eventually("waking progress", || progress(&engine, &session, 1)).await;
        assert_eq!(reports, [json!({
            "title":CHILD_TITLE,"body":CHILD_RESULT,"wake":1,"origin":{"agent_id":child_id}
        })]);
        assert!(engine.returned(&session).is_none());

        child.finish(CHILD_RESULT);
        let result = eventually("child result", || engine.returned(&session)).await;
        assert_eq!(result["title"], reports[0]["title"]);
        assert_eq!(result["body"], reports[0]["body"]);
        assert_eq!(result["origin"], reports[0]["origin"]);
        parent.finish("Parent completed the first round");
        let parent = model.next().await;
        let input = parent.request["input"].to_string();
        assert!(input.contains("subagent_message") && input.contains("subagent_result"));
        let received = engine.journal(&session, MAIN).into_iter()
            .find(|row| row.kind == "input.received" && row.content["request_id"] == result["request_id"])
            .unwrap();
        assert_eq!(received.content["kind"], "subagent_result");
        parent.finish("Parent read the reports and result");
        engine.stop().await;
    }

    fn assert_invalid(engine: &Engine, session: &str, agent: &str, call: &str) {
        let rows = engine.journal(session, agent);
        let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call).unwrap();
        assert_eq!(ended.content["message"]["outcome"], "invalid_params");
        assert!(!rows.iter().any(|row| matches!(row.kind.as_str(), "tool.dispatched" | "approval.started")
            && row.content["call_id"] == call));
    }

    // @proves PM-05
    #[tokio::test]
    async fn child_permission_rule_requires_approval_before_delivering_the_report() {
        let engine = Engine::start().await;
        let mut model = Responses::start().await;
        let session = engine.submit_first_message("parent-progress-approval", json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL]},
            "models":[model.model("parent","parent"),model.model("child","child")],
            "subagents":[{"name":"explore","description":"Report progress","model_policy":{"model_id":"child"},"tools":[SEND]}],
            "permission":{"preset":"workspace_default","rules":[
                {"tools":SEND,"agents":"subagent","decision":"ask","reason":"Review progress before delivery"},
            ]},
        })).await;
        model.next().await.dispatch(CALL, &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}));
        let first = model.next().await;
        let second = model.next().await;
        let (parent, child) = if first.request["model"] == "parent" {
            (first, second)
        } else {
            (second, first)
        };
        let child_id = anywhere_engine_store::store::child_agent_id_for(&session, CALL).unwrap();
        let report = json!({"title":"Approval report","body":"Waiting for a decision"});
        child.tool("request-approval", SEND, &report);
        let approval = eventually("child progress approval", || {
            engine.journal(&session, &child_id).into_iter()
                .find(|row| row.kind == "approval.started")
                .map(|row| row.content)
        }).await;
        assert_eq!(approval["action"]["arguments"], report);
        assert_eq!(progress(&engine, &session, 0), Some(Vec::new()));
        let receipt = engine.post("/sessions/blocks/respond", json!({
            "session_id":session,"block_id":approval["block_id"],"response":{"kind":"approval","decision":"approved"},
        })).await;
        assert_eq!(receipt["status"], "recorded");
        let child = model.next().await;
        assert_eq!(model_tool_result(&child.request, "request-approval").split_once('>').unwrap().1, r#"{"status":"sent"}</tool-result>"#);
        let messages = eventually("approved report", || progress(&engine, &session, 1)).await;
        assert_eq!(messages[0]["title"], report["title"]);
        assert_eq!(messages[0]["body"], report["body"]);
        assert_eq!(messages[0]["wake"], 1, "SA-13: the producer sets the wake flag");
        let rows = engine.journal(&session, &child_id);
        let dispatch = one(&rows, "tool.dispatched");
        assert_eq!(dispatch.content["block_id"], approval["block_id"]);
        assert_eq!(dispatch.delivery_digest.as_ref().map(String::len), Some(64));
        child.finish(CHILD_RESULT);
        eventually("child result", || engine.returned(&session)).await;
        parent.finish("Parent completed the first round");
        model.next().await.finish("Parent read the approved report");
        engine.stop().await;
    }

    fn assert_report_commit(engine: &Engine, session: &str, agent: &str, call: &str) {
        let rows = engine.journal(session, agent);
        let dispatch = rows.iter().find(|row| row.kind == "tool.dispatched" && row.content["call_id"] == call).unwrap();
        let ended = rows.iter().find(|row| row.kind == "tool.ended" && row.content["call_id"] == call).unwrap();
        assert_eq!(dispatch.content["allow_basis"]["source"], "readonly");
        assert_eq!(dispatch.delivery_digest.as_ref().map(String::len), Some(64));
        assert_eq!(ended.seq, dispatch.seq + 1);
        assert!(same_commit(&rows, dispatch, ended), "dispatch and its result share one commit");
        assert_eq!(ended.content["outcome"], "completed");
    }

    fn progress(engine: &Engine, session: &str, expected: usize) -> Option<Vec<Value>> {
        let mut statement = engine.db.prepare_cached(
            "SELECT json_object('title',title,'body',body,'wake',wake,'origin',json(origin))
             FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='subagent_message' ORDER BY arrival",
        ).unwrap();
        let messages = statement.query_map([session, MAIN], |row| {
            let raw: String = row.get(0)?;
            Ok(serde_json::from_str(&raw).unwrap())
        }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        (messages.len() == expected).then_some(messages)
    }
}
