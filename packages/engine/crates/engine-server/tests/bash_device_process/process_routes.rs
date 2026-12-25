// @proves DO-12 DO-13 DO-14

use super::*;
use reqwest::{Response, StatusCode};

const LIST: &str = "/v1/sessions/processes/directory";
const LOG: &str = "/v1/sessions/processes/log";
const STOP: &str = "/v1/sessions/processes/stop";

struct Fixture {
    engine: Engine,
    session: String,
    db: Connection,
    root: std::path::PathBuf,
    _model: Model,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let engine = Engine::start(&root, true).await;
        let model = Model::start(vec![
            (
                "original",
                json!({"intent":"Original fixture process", "timeout_ms":1000,
                "command":"echo $$ > original.pid; printf 'éb'; exec /bin/sleep 60"}),
            ),
            (
                "other",
                json!({"intent":"Unrelated fixture process", "timeout_ms":1000,
                "command":"echo $$ > other.pid; printf 'other'; exec /bin/sleep 60"}),
            ),
        ])
        .await;
        let session = engine.run(&model, &root, &root).await;
        let db = open_db(&root);
        until(|| (endings(&db).len() == 2).then_some(())).await;
        Self {
            engine,
            session,
            db,
            root,
            _model: model,
            _dir: dir,
        }
    }

    fn handle(&self, call: &str) -> String {
        let rows = endings(&self.db);
        rows.iter().find(|row| row["call_id"] == call).unwrap()["background_process"]["process_id"]
            .as_str()
            .expect("fixture must receive a real Device process handle")
            .to_owned()
    }

    fn input(&self, call: &str) -> Value {
        json!({"session_id":self.session, "agent_id":"m", "process_id":self.handle("original"), "call_id":call})
    }

    async fn send(&self, path: &str, body: Value, token: &str) -> Response {
        self.engine
            .client
            .post(format!("{}{path}", self.engine.endpoint))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .unwrap()
    }

    fn pid(&self, call: &str) -> rustix::process::Pid {
        pid(&self.root.join(format!("{call}.pid")))
            .expect("fixture must write its PID before dispatch receipt")
    }
}

// @scenario device-entry-processes@0adc115ce2a5ffa4
// @scenario process-fact-reads@375051b3c253f101
#[tokio::test]
async fn list_uses_the_original_runtime_status_and_keeps_the_settled_record() {
    let fixture = Fixture::start().await;
    let pid = fixture.pid("original");
    let listing = fixture
        .engine
        .post(LIST, json!({"session_id":fixture.session}))
        .await;
    assert_eq!(listing["registered"]["entries"].as_array().unwrap().len(), 2);
    let handle = fixture.handle("original");
    let lookup = |value: &Value| {
        value["registered"]["entries"]
            .as_array().unwrap().iter()
            .chain(value["history"]["entries"].as_array().unwrap())
            .find(|record| record["process_id"] == handle)
            .unwrap()
            .clone()
    };
    let record = lookup(&listing);
    assert_eq!(record["call_id"], "original");
    assert_eq!(record["agent_id"], "m");
    assert_eq!(record["device"], "host-ref");
    assert_eq!(
        record["command"],
        "echo $$ > original.pid; printf 'éb'; exec /bin/sleep 60"
    );
    assert_eq!(record["cwd"], fixture.root.display().to_string());
    assert_eq!(record["state"], "running");
    assert_eq!(record["registered"], true);
    assert_eq!(record["active"], true);
    assert!(record["started_at"].is_number());
    assert!(record["finished_at"].is_null());

    assert_eq!(
        fixture.engine.post(STOP, fixture.input("original")).await["status"],
        "stopped"
    );
    let deadline = Instant::now() + DEADLINE;
    loop {
        let listing = fixture
            .engine
            .post(LIST, json!({"session_id":fixture.session}))
            .await;
        let record = lookup(&listing);
        if record["registered"] == false {
            assert_eq!(listing["registered"]["entries"].as_array().unwrap().len(), 1);
            assert_eq!(record["state"], "stopped");
            assert_eq!(record["active"], false);
            assert_eq!(
                record["command"],
                "echo $$ > original.pid; printf 'éb'; exec /bin/sleep 60"
            );
            assert_eq!(record["cwd"], fixture.root.display().to_string());
            assert!(record["finished_at"].is_number());
            assert!(record["duration_ms"].as_f64().unwrap() >= 0.0);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "waiter did not settle the original start"
        );
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        rustix::process::test_kill_process(pid),
        Err(rustix::io::Errno::SRCH)
    );
    fixture.engine.stop().await;
}

struct Events {
    response: Response,
    remaining: Vec<u8>,
}

impl Events {
    fn new(response: Response) -> Self {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        Self {
            response,
            remaining: Vec::new(),
        }
    }

    async fn next(&mut self) -> Option<(String, Value)> {
        loop {
            if let Some(index) = self.remaining.windows(2).position(|w| w == b"\n\n") {
                let frame: Vec<_> = self.remaining.drain(..index + 2).collect();
                let text = std::str::from_utf8(&frame).unwrap();
                if text.starts_with(':') {
                    continue;
                }
                let mut lines = text.lines();
                let name = lines.next().unwrap().strip_prefix("event: ").unwrap();
                let payload = lines.next().unwrap().strip_prefix("data: ").unwrap();
                return Some((name.to_owned(), serde_json::from_str(payload).unwrap()));
            }
            let Some(bytes) = self.response.chunk().await.unwrap() else {
                assert!(self.remaining.is_empty());
                return None;
            };
            self.remaining.extend_from_slice(&bytes);
        }
    }
}

#[tokio::test]
async fn log_uses_byte_offsets_and_observes_exit_without_file_read_scope() {
    let fixture = Fixture::start().await;
    let pid = fixture.pid("original");
    let mut events = Events::new(
        fixture
            .send(LOG, fixture.input("original"), &fixture.engine.token)
            .await,
    );
    assert_eq!(
        events.next().await.unwrap(),
        (
            "log".into(),
            json!({"data":"éb", "base_offset":0, "next_offset":3})
        )
    );
    drop(events);
    assert!(rustix::process::test_kill_process(pid).is_ok());

    let mut resumed = fixture.input("original");
    resumed["offset"] = json!(2);
    let mut events = Events::new(
        fixture
            .send(LOG, resumed.clone(), &fixture.engine.token)
            .await,
    );
    assert_eq!(
        events.next().await.unwrap(),
        (
            "log".into(),
            json!({"data":"b", "base_offset":2, "next_offset":3})
        )
    );
    assert_eq!(
        fixture.engine.post(STOP, fixture.input("original")).await["status"],
        "stopped"
    );
    assert_eq!(
        events.next().await.unwrap(),
        ("end".into(), json!({"reason":"exited"}))
    );
    assert!(events.next().await.is_none());
    assert_eq!(
        rustix::process::test_kill_process(pid),
        Err(rustix::io::Errno::SRCH)
    );

    let mut history = Events::new(fixture.send(LOG, resumed, &fixture.engine.token).await);
    assert_eq!(
        history.next().await.unwrap(),
        (
            "log".into(),
            json!({"data":"b", "base_offset":2, "next_offset":3})
        )
    );
    assert_eq!(
        history.next().await.unwrap(),
        ("end".into(), json!({"reason":"exited"}))
    );
    fixture.engine.stop().await;
}

#[tokio::test]
async fn stop_requires_the_exact_start_and_terminates_only_that_pid() {
    let fixture = Fixture::start().await;
    let original = fixture.pid("original");
    let other = fixture.pid("other");
    let stale = fixture
        .send(STOP, fixture.input("other"), &fixture.engine.token)
        .await;
    assert_eq!(stale.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        stale.json::<Value>().await.unwrap()["error"],
        "PROCESS_NOT_FOUND"
    );
    assert!(rustix::process::test_kill_process(original).is_ok());
    assert!(rustix::process::test_kill_process(other).is_ok());
    assert_eq!(
        fixture.engine.post(STOP, fixture.input("original")).await["status"],
        "stopped"
    );
    assert_eq!(
        rustix::process::test_kill_process(original),
        Err(rustix::io::Errno::SRCH)
    );
    assert!(rustix::process::test_kill_process(other).is_ok());
    fixture.engine.stop().await;
}

// @scenario device-selection-edges@7e4151ca300a27bf
#[tokio::test]
async fn log_and_stop_do_not_guess_a_device_for_a_registration_without_one() {
    let fixture = Fixture::start().await;
    let original = fixture.pid("original");
    let process_id = fixture.handle("original");
    let writer = Connection::open(fixture.root.join("fixture.db")).unwrap();
    let update_device = |device: &str| {
        assert_eq!(writer.execute(
            "UPDATE background_process SET device_id = ?1
             WHERE session_id = ?2 AND agent_id = 'm' AND process_id = ?3",
            rusqlite::params![device, fixture.session, process_id],
        ).unwrap(), 1);
    };
    update_device("");
    let stopped = fixture.send(STOP, fixture.input("original"), &fixture.engine.token).await;
    assert_eq!(stopped.status(), StatusCode::BAD_REQUEST);
    assert_eq!(stopped.json::<Value>().await.unwrap()["error"], "DEVICE_NOT_FOUND");
    let log = fixture.send(LOG, fixture.input("original"), &fixture.engine.token).await;
    assert_eq!(log.status(), StatusCode::BAD_REQUEST);
    // The registration no longer matches its committed startup declaration.
    assert_eq!(log.json::<Value>().await.unwrap()["error"], "PROCESS_NOT_FOUND");
    assert!(rustix::process::test_kill_process(original).is_ok());
    update_device("host-ref");
    assert_eq!(fixture.engine.post(STOP, fixture.input("original")).await["status"], "stopped");
    fixture.engine.stop().await;
}

#[tokio::test]
async fn another_authenticated_product_cannot_list_read_or_stop_session_processes() {
    let fixture = Fixture::start().await;
    let (token, _transport) = Engine::register(
        &fixture.engine.client,
        &fixture.engine.endpoint,
        "other-process-product",
    )
    .await;
    for (path, payload) in [
        (LIST, json!({"session_id":fixture.session})),
        (LOG, fixture.input("original")),
        (STOP, fixture.input("original")),
    ] {
        let response = fixture.send(path, payload, &token).await;
        assert!(matches!(
            response.status(),
            StatusCode::NOT_FOUND | StatusCode::FORBIDDEN | StatusCode::BAD_REQUEST
        ));
        let json: Value = response.json().await.unwrap();
        assert_eq!(
            json["error"], "AGENT_NOT_FOUND",
            "{path} must enforce owner access"
        );
    }
    assert!(rustix::process::test_kill_process(fixture.pid("original")).is_ok());
    fixture.engine.stop().await;
}

// A background start made through a Device locator must register a workspace
// that references that Device (BP-01), not the active workspace: later log,
// stop and waiter routes resolve the Device through the registration's
// workspace column and misroute when it names another Device.
// @scenario locator-background-registration@9df3c956bb6f023a
#[tokio::test]
async fn a_locator_start_registers_a_workspace_that_locates_its_device() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let active_dir = root.join("active");
    let remote_dir = root.join("remote");
    fs::create_dir(&active_dir).unwrap();
    fs::create_dir(&remote_dir).unwrap();
    let engine = Engine::start_with(
        &root,
        json!([
            "file.stat", "exec",
            "process.status", "process.log", "process.wait", "process.terminate"
        ]),
        None,
    )
    .await;
    let call = "locator-start";
    let model = Model::start_with_tools(
        vec![(
            call,
            "Bash",
            json!({
                "intent":"Background start through a Device locator",
                "timeout_ms":1000,
                "command":"echo $$ > locator.pid; printf remote; exec /bin/sleep 60",
                "cwd":format!("file://second-device/{}", remote_dir.display()),
            }),
        )],
        None,
    )
    .await;
    let opened = engine
        .post(
            "/sessions/create",
            json!({"request_id":"locator-session", "main_agent_id":"m"}),
        )
        .await;
    let session = opened["session_id"].as_str().unwrap();
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Bash"]},
        "models":[{"id":"fixture","name":"fixture","provider":"openai-responses",
            "base_url":model.endpoint,"max_retries":0}],
        "devices":{"list":[{"id":"first-device","type":"local","root":root},
                           {"id":"second-device","type":"local","root":remote_dir}]},
        "workspaces":{"active":"active-ws","list":[
            {"id":"active-ws","device":"first-device","path":active_dir},
            {"id":"remote-ws","device":"second-device","path":remote_dir}]},
        "permission":{"preset":"workspace_default"},
    });
    assert_eq!(
        engine
            .post(
                "/sessions/inputs/submit",
                json!({"session_id":session,"request_id":"locator-input",
                    "input":{"kind":"message","text":"Start on the second device."},
                    "config":config}),
            )
            .await,
        json!({"status":"accepted","request_id":"locator-input"})
    );
    let db = open_db(&root);
    let rows = until(|| {
        let rows = endings(&db);
        (rows.len() == 1).then_some(rows)
    })
    .await;
    let background = &rows[0]["background_process"];
    assert_eq!(rows[0]["call_id"], call);
    assert_eq!(background["device_id"], "second-device");
    // The registration's workspace locates the second Device even though the
    // active workspace points at the first.
    assert_eq!(background["workspace"], "remote-ws");
    assert_eq!(
        background["command"],
        "echo $$ > locator.pid; printf remote; exec /bin/sleep 60"
    );
    assert_eq!(background["cwd"], remote_dir.display().to_string());
    let process_id = background["process_id"].as_str().unwrap();
    let registered = db
        .query_row(
            "SELECT device_id, workspace_id FROM background_process
             WHERE session_id = ?1 AND agent_id = 'm' AND process_id = ?2",
            [session, process_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .unwrap();
    assert_eq!(registered, ("second-device".to_owned(), "remote-ws".to_owned()));
    let pid = pid(&remote_dir.join("locator.pid")).unwrap();

    let send = |route: &str, payload: Value| {
        engine
            .client
            .post(format!("{}{route}", engine.endpoint))
            .bearer_auth(&engine.token)
            .json(&payload)
            .send()
    };
    let selection = json!({"session_id":session,"agent_id":"m","process_id":process_id,"call_id":call});

    // The log route resolves the Device through the registered workspace.
    let mut log = Events::new(send(LOG, selection.clone()).await.unwrap());
    let (event, data) = timeout(DEADLINE, log.next()).await.unwrap().unwrap();
    assert_eq!(event, "log");
    assert_eq!(data["data"], "remote");
    drop(log);

    // Stopping terminates exactly the process on that Device, and the waiter
    // settles through the same workspace-located route.
    assert_eq!(
        engine.post(STOP, selection).await["status"],
        "stopped"
    );
    let settled = until(|| {
        db.query_row(
            "SELECT count(*) FROM background_process WHERE session_id = ?1",
            [session],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        .eq(&0)
        .then_some(())
    })
    .await;
    drop(settled);
    assert_eq!(rustix::process::test_kill_process(pid), Err(rustix::io::Errno::SRCH));
    // The completion notice is durable in the journal: the waiter settled the
    // stopped process through the workspace-located route.
    let notified = until(|| {
        db.query_row(
            "SELECT count(*) FROM journal AS j, json_each(j.content, '$.messages') AS m
             WHERE j.session_id = ?1 AND j.type = 'input.received'
               AND json_extract(m.value, '$.kind') = 'background_process'",
            [session],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        .gt(&0)
        .then_some(())
    })
    .await;
    drop(notified);
    engine.stop().await;
}

// @scenario device-removal-boundaries@839741e88d826796
#[tokio::test]
async fn removing_the_current_device_keeps_the_workspace_and_live_process_registration() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let original = root.join("original");
    let backup = root.join("backup");
    fs::create_dir(&original).unwrap();
    fs::create_dir(&backup).unwrap();
    fs::write(original.join("marker.txt"), "original workspace").unwrap();
    fs::write(backup.join("marker.txt"), "backup workspace").unwrap();
    let engine = Engine::start_with(
        &root,
        json!(["file.stat", "file.read", "exec", "process.status", "process.log", "process.wait", "process.terminate"]),
        None,
    ).await;
    let start = Model::start_with_tools(vec![
        ("read-original", "Read", json!({"path":"marker.txt"})),
        ("start-original", "Bash", json!({"command":"echo $$ > original.pid; printf running; exec /bin/sleep 120",
            "intent":"Keep the isolated process running", "timeout_ms":1000})),
    ], None).await;
    let opened = engine.post("/sessions/create", json!({"request_id":"device-removal", "main_agent_id":"m"})).await;
    let session = opened["session_id"].as_str().unwrap();
    let mut config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Read","Bash"]},
        "models":[{"id":"fixture","name":"fixture","provider":"openai-responses",
            "base_url":start.endpoint,"max_retries":0}],
        "devices":{"list":[{"id":"original-device","type":"local","root":original},
                             {"id":"backup-device","type":"local","root":backup}]},
        "workspaces":{"active":"original","list":[{"id":"original","device":"original-device","path":original},
                                                     {"id":"backup","device":"backup-device","path":backup}]},
        "permission":{"preset":"workspace_default"},
    });
    let db = open_db(&root);
    let read_terminal = |request_count: i64| {
        let count: i64 = db.query_row(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'run.ended'",
            [session], |row| row.get(0),
        ).unwrap();
        (count == request_count).then(|| endings(&db))
    };
    assert_eq!(engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"start",
        "input":{"kind":"message","text":"Use the original workspace."},"config":config,
    })).await, json!({"status":"accepted","request_id":"start"}));
    let rows = until(|| read_terminal(1)).await;
    let result = |call| rows.iter().find(|row| row["call_id"] == call).unwrap();
    assert_eq!(result("read-original")["message"]["content"], "original workspace");
    let process = &result("start-original")["background_process"];
    let process_id = process["process_id"].as_str().unwrap();
    let original_pid = pid(&original.join("original.pid")).unwrap();
    let read_registration = || {
        db.query_row(
            "SELECT json_array(call_id, device_id, stable_device_id, runtime_instance_id, workspace_id, note, registered_at)
             FROM background_process WHERE session_id = ?1 AND agent_id = 'm' AND process_id = ?2",
            [session, process_id], |row| row.get::<_, String>(0),
        ).optional().unwrap().map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
    };
    let registration = read_registration().expect("the original process has a durable registration");
    assert_eq!(registration[0], process["execution_call_id"]);
    assert_eq!(registration[1], "original-device");
    assert_eq!(registration[2], process["stable_device_id"]);
    assert_eq!(registration[3], process["runtime_instance_id"]);
    assert_eq!(registration[4], "original");
    let selection = json!({"session_id":session,"agent_id":"m","process_id":process_id,"call_id":"start-original"});
    let send = |route, payload: Value| {
        engine.client.post(format!("{}{route}", engine.endpoint))
            .bearer_auth(&engine.token).json(&payload).send()
    };
    let mut initial_log = Events::new(send(LOG, selection.clone()).await.unwrap());
    let (event, data) = timeout(DEADLINE, initial_log.next()).await.unwrap().unwrap();
    assert_eq!(event, "log");
    assert_eq!(data["data"], "running");
    drop(initial_log);

    let after_removal = Model::start_with_tools(vec![
        ("read-removed", "Read", json!({"path":"marker.txt"})),
        ("bash-removed", "Bash", json!({"command":"printf unexpected > fallback-marker.txt"})),
    ], None).await;
    config["models"][0]["base_url"] = json!(after_removal.endpoint);
    config["devices"]["list"].as_array_mut().unwrap().remove(0);
    assert_eq!(engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"remove",
        "input":{"kind":"message","text":"Keep the referenced workspace."},"config":config,
    })).await, json!({"status":"accepted","request_id":"remove"}));
    let after = until(|| read_terminal(2)).await;
    let opening = engine.post("/sessions/timeline/read", json!({"session_id":session})).await;
    let agent = &opening["snapshot"]["agents"][0];
    assert_eq!(agent["agent_id"], "m");
    assert_eq!(agent["config_request_id"], "remove");
    assert_eq!(agent["workspace"]["id"], "original");
    assert_eq!(agent["workspace"]["cwd"], json!(original));
    assert_eq!(agent["workspace"]["list"][0]["device"], "original-device");
    let before_model = start.seen.lock().await;
    let after_model = after_removal.seen.lock().await;
    let declared = before_model[0]["tools"].as_array().unwrap();
    for tool in ["Read", "Bash"] {
        assert!(declared.iter().any(|entry| entry["name"] == tool));
    }
    assert_eq!(after_model[0]["tools"], before_model[0]["tools"]);
    for call in ["read-removed", "bash-removed"] {
        let result = after.iter().find(|row| row["call_id"] == call).unwrap();
        assert_eq!(result["outcome"], "denied", "{call}");
        assert_eq!(result["deny_basis"]["source"], "device_binding", "{call}");
        assert_eq!(result["deny_basis"]["code"], "DEVICE_NOT_FOUND", "{call}");
        assert!(model_tool_output(&after_model[1], call).contains("not in the current configuration"));
        let dispatched: i64 = db.query_row(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND call_id = ?2
             AND type IN ('tool.dispatched', 'approval.started')",
            [session, call], |row| row.get(0),
        ).unwrap();
        assert_eq!(dispatched, 0, "{call}");
    }
    drop(before_model);
    drop(after_model);
    for workspace in [&original, &backup] {
        assert!(!workspace.join("fallback-marker.txt").exists());
    }
    let stopped = send(STOP, selection.clone()).await.unwrap();
    assert_eq!(stopped.status(), StatusCode::BAD_REQUEST);
    assert_eq!(stopped.json::<Value>().await.unwrap()["error"], "DEVICE_NOT_FOUND");
    let mut log = Events::new(send(LOG, selection.clone()).await.unwrap());
    let (event, data) = timeout(DEADLINE, log.next()).await.unwrap().unwrap();
    assert_eq!(event, "error");
    assert_eq!(data["code"], "DEVICE_NOT_FOUND");
    assert!(timeout(DEADLINE, log.next()).await.unwrap().is_none());
    assert_eq!(read_registration(), Some(registration.clone()));
    assert!(rustix::process::test_kill_process(original_pid).is_ok());

    // A deliberate selection still works and does not reroute the old process.
    let read_backup = Model::start_with_tools(vec![("read-backup", "Read", json!({"path":"marker.txt"}))], None).await;
    config["models"][0]["base_url"] = json!(read_backup.endpoint);
    config["workspaces"]["active"] = json!("backup");
    assert_eq!(engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"select-backup",
        "input":{"kind":"message","text":"Select the backup workspace."},"config":config,
    })).await, json!({"status":"accepted","request_id":"select-backup"}));
    let after = until(|| read_terminal(3)).await;
    let result = after.iter().find(|row| row["call_id"] == "read-backup").unwrap();
    assert_eq!(result["outcome"], "completed");
    assert_eq!(result["message"]["content"], "backup workspace");
    let stopped = send(STOP, selection).await.unwrap();
    assert_eq!(stopped.status(), StatusCode::BAD_REQUEST);
    assert_eq!(stopped.json::<Value>().await.unwrap()["error"], "DEVICE_NOT_FOUND");
    assert_eq!(read_registration(), Some(registration));
    assert!(rustix::process::test_kill_process(original_pid).is_ok());
    let notifications: i64 = db.query_row(
        "SELECT (SELECT count(*) FROM inbox WHERE session_id = ?1 AND kind = 'background_process') +
                (SELECT count(*) FROM journal AS j, json_each(j.content, '$.messages') AS m
                 WHERE j.session_id = ?1 AND j.type = 'input.received'
                   AND json_extract(m.value, '$.kind') = 'background_process')",
        [session], |row| row.get(0),
    ).unwrap();
    assert_eq!(notifications, 0);
    engine.stop().await;
}

#[tokio::test]
async fn a_fork_cannot_observe_or_stop_the_inherited_process() {
    let fixture = Fixture::start().await;
    let run_id = until(|| {
        fixture.db.query_row(
            "SELECT run_id FROM journal WHERE session_id = ?1 AND type = 'run.ended' ORDER BY seq LIMIT 1",
            [&fixture.session], |row| row.get::<_, String>(0),
        ).ok()
    })
    .await;
    let timeline = fixture.engine.post(
        "/sessions/timeline/read", json!({"session_id":fixture.session}),
    ).await;
    let checkpoint = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == run_id)
        .and_then(|item| item["fork_checkpoint_id"].as_str())
        .expect("completed process Run publishes a fork checkpoint");
    let fork = fixture
        .engine
        .post(
            "/sessions/fork",
            json!({
                "session_id":fixture.session,
                "request_id":"fixture-fork",
                "checkpoint_id":checkpoint,
            }),
        )
        .await;
    assert_eq!(fork["status"], "created");
    assert_eq!(fork["main_agent_id"], "m");
    assert_eq!(fork["request_id"], "fixture-fork");
    let record = fixture
        .engine
        .post(LIST, json!({"session_id":fork["session_id"]}))
        .await;
    assert_eq!(record["registered"]["entries"], json!([]));
    assert_eq!(record["history"]["entries"], json!([]));
    let mut input = fixture.input("original");
    input["session_id"] = fork["session_id"].clone();
    for path in [LOG, STOP] {
        let response = fixture
            .send(path, input.clone(), &fixture.engine.token)
            .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"],
            "PROCESS_NOT_FOUND"
        );
    }
    assert!(rustix::process::test_kill_process(fixture.pid("original")).is_ok());
    fixture.engine.stop().await;
}

// @scenario process-fact-reads@375051b3c253f101
#[tokio::test]
async fn runtime_replacement_requires_file_scope_and_a_new_cursor_but_cannot_confirm_stop() {
    let fixture = Fixture::start().await;
    let input = fixture.input("original");
    let original = fixture.pid("original");
    let token = fixture.engine.token.clone();
    fixture.engine.stop().await;
    assert_eq!(
        rustix::process::test_kill_process(original),
        Err(rustix::io::Errno::SRCH)
    );

    let engine = Engine::start_with(
        &fixture.root,
        json!(["file.stat", "process.status", "process.terminate"]),
        Some(token.clone()),
    )
    .await;
    let call = |engine: &Engine, path, value| {
        engine
            .client
            .post(format!("{}{path}", engine.endpoint))
            .bearer_auth(&token)
            .json(&value)
    };
    let stop = call(&engine, STOP, input.clone()).send().await.unwrap();
    assert_eq!(stop.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        stop.json::<Value>().await.unwrap()["error"],
        "PROCESS_NOT_FOUND"
    );
    let listed = engine
        .post(LIST, json!({"session_id":fixture.session}))
        .await;
    let record = listed["registered"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["call_id"] == "original")
        .unwrap();
    assert_eq!(record["registered"], true);
    assert_eq!(record["state"], "unknown");
    assert_eq!(record["active"], false);

    let mut denied = Events::new(call(&engine, LOG, input.clone()).send().await.unwrap());
    let denied_frame = denied.next().await.unwrap();
    assert_eq!(denied_frame.0, "error");
    assert_eq!(denied_frame.1["code"], "PERMISSION_DENIED");
    assert!(denied.next().await.is_none());
    engine.stop().await;

    let engine = Engine::start_with(
        &fixture.root,
        json!(["file.stat", "file.read"]),
        Some(token.clone()),
    )
    .await;
    let mut resumed = input.clone();
    resumed["offset"] = json!(2);
    let mut unavailable = Events::new(call(&engine, LOG, resumed).send().await.unwrap());
    let failed = unavailable.next().await.unwrap();
    assert_eq!(failed.0, "error");
    assert_eq!(failed.1["code"], "PROCESS_LOG_UNAVAILABLE");
    assert!(unavailable.next().await.is_none());

    let mut snapshot = Events::new(call(&engine, LOG, input).send().await.unwrap());
    assert_eq!(
        snapshot.next().await.unwrap(),
        (
            "log".into(),
            json!({"data":"éb", "base_offset":0,"next_offset":3,"mode":"file_snapshot"})
        )
    );
    assert_eq!(
        snapshot.next().await.unwrap(),
        ("end".into(), json!({"reason":"exited"}))
    );
    assert!(snapshot.next().await.is_none());
    engine.stop().await;
}

#[tokio::test]
async fn established_log_observation_stops_delivering_after_product_key_rotation() {
    let fixture = Fixture::start().await;
    let mut events = Events::new(
        fixture
            .send(LOG, fixture.input("original"), &fixture.engine.token)
            .await,
    );
    assert_eq!(
        events.next().await.unwrap(),
        (
            "log".into(),
            json!({"data":"éb", "base_offset":0, "next_offset":3})
        )
    );
    Engine::register(&fixture.engine.client, &fixture.engine.endpoint, PRODUCT).await;
    let (kind, detail) = timeout(Duration::from_secs(10), events.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kind, "error");
    assert_eq!(detail["code"], "UNAUTHORIZED");
    assert!(events.next().await.is_none());
    assert!(rustix::process::test_kill_process(fixture.pid("original")).is_ok());
    let rejected = fixture
        .send(STOP, fixture.input("original"), &fixture.engine.token)
        .await;
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    fixture.engine.stop().await;
}
