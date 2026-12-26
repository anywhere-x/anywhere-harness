//! Abandonment and retained logs against the native macOS shell.

use super::*;
use tokio::{sync::mpsc, time::{Instant, sleep}};

// The full identity scenario also covers reusing an abandoned registration.
// @scenario process-outcome-abandon-identity@0344c28955f5bcd7
// @scenario process-outcome-idempotent@7c9fdf78c755f4da
#[tokio::test]
async fn local_observer_settles_a_real_background_exit() {
    const DIRECTORY: &str = "/v1/sessions/processes/directory";
    const PAGE_SIZE: i32 = 64;
    const LAST: i32 = 1136;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    fs::create_dir(&workspace).unwrap();
    let master = rand::random::<[u8; 32]>();
    // The Local launcher requires unrestricted POSIX roots for Bash admission.
    // The command below remains sandboxed with writes limited to its fixture workspace.
    let engine = Engine::start(&root, &master, Some(json!({
        "profile_dir":root.join("device-profile"),
        "device_executable":fixture_device_binary::device_binary(),
        "scope":{"operations":["file.stat","file.read","exec","process.status","process.log","process.wait"],
            "read_roots":["/"],"write_roots":["/"],"deny_roots":[],"allow_unsandboxed":false},
    }))).await;
    let owner = jwt(OWNER, &engine.product(OWNER).await, "1");
    let (status, created) = engine.request("/sessions/create", Some(&owner),
        json!({"request_id":"fixture-local", "main_agent_id":MAIN})).await;
    assert_eq!(status, StatusCode::OK);
    let session = created["session_id"].as_str().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let model = tokio::spawn(serve_local_fixture_model(listener, "fixture-release", "fixture-call"));
    let (status, receipt) = engine.request("/sessions/inputs/submit", Some(&owner), json!({
        "session_id":session,"request_id":"fixture-input",
        "input":{"kind":"message","text":"Read the fixture gate."},
        "config":{
            "agent":{"name":MAIN,"model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model_url,"max_retries":0}],
            "devices":{"list":[{"id":ALIAS,"type":"local","root":root}]},
            "workspaces":{"active":"fixture-workspace","list":[{"id":"fixture-workspace","path":workspace,"device":ALIAS}]},
            "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
                "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":[]}},"rules":[]},
        },
    })).await;
    assert_eq!(status, StatusCode::OK, "{}", receipt["error"]);
    assert_eq!(receipt, json!({"status":"accepted","request_id":"fixture-input"}));
    let db = Connection::open_with_flags(root.join("engine.db"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let declaration = timeout(BUDGET, async {
        loop {
            use rusqlite::OptionalExtension;
            let content: Option<String> = db.query_row(
                "SELECT j.content FROM journal AS j JOIN background_process AS b USING (session_id, agent_id)
                 WHERE j.session_id = ?1 AND j.type = 'tool.ended'
                   AND b.process_id = json_extract(j.content, '$.background_process.process_id')",
                [session], |row| row.get(0),
            ).optional().unwrap();
            if let Some(content) = content {
                break serde_json::from_str::<Value>(&content).unwrap()["background_process"].clone();
            }
            sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap_or_else(|_| {
        let journal = db.prepare(
            "SELECT type, json_extract(content, '$.outcome'), json_extract(content, '$.reason'),
                    json_extract(content, '$.deny_basis'), json_extract(content, '$.message.content')
             FROM journal WHERE session_id = ?1 ORDER BY seq",
        ).unwrap().query_map([session], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?, row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?))
        }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        panic!("the original ToolEnded must commit a live registration: {journal:?}");
    });
    let seed = Connection::open(root.join("engine.db")).unwrap();
    seed.busy_timeout(Duration::from_secs(1)).unwrap();
    let mut pages = Vec::new();
    for (first, last) in [(1001, LAST), (1, 1000)] {
        assert_eq!(seed.execute(
            "WITH RECURSIVE cold(i) AS (VALUES (?4) UNION ALL SELECT i + 1 FROM cold WHERE i < ?5)
             INSERT INTO view_process_directory (product_id, session_id, agent_id, process_id,
                 device_id, call_id, note, start_seq, registered_at, registered, outcome, rev)
             SELECT ?1, ?2, ?3, 'fixture-cold', 'fixture-cold-device', printf('cold-%04d', i),
                 'Cold fixture process', 10000 + i, 1, 0, 'completed', 1 FROM cold",
            params![OWNER, session, MAIN, first, last],
        ).unwrap(), usize::try_from(last - first + 1).unwrap());
        let started = Instant::now();
        let (status, opening) = engine.request(DIRECTORY, Some(&owner), json!({"session_id":session})).await;
        let open_elapsed = started.elapsed();
        assert_eq!(status, StatusCode::OK);
        let [registered] = opening["registered"]["entries"].as_array().unwrap().as_slice()
            else { panic!("expected the one registered process") };
        assert_eq!(registered["call_id"], declaration["execution_call_id"]);
        assert_eq!(registered["registered"], true);

        let started = Instant::now();
        let (status, page) = engine.request(DIRECTORY, Some(&owner), json!({
            "session_id":session,"before":opening["history"]["before"],
        })).await;
        let page_elapsed = started.elapsed();
        assert_eq!(status, StatusCode::OK);
        for (history, newest) in [(&opening["history"], LAST), (&page["page"], LAST - PAGE_SIZE)] {
            assert!(history["before"].is_string());
            let entries = history["entries"].as_array().unwrap();
            assert_eq!(entries.len(), PAGE_SIZE as usize);
            for (entry, index) in entries.iter().zip((newest - PAGE_SIZE + 1..=newest).rev()) {
                assert_eq!(entry["call_id"], format!("cold-{index:04}"));
                assert_eq!(entry["state"], "completed");
            }
        }
        let open_bytes = opening.to_string().len();
        let page_bytes = page.to_string().len();
        let history_count = if first == 1001 { 136 } else { LAST };
        eprintln!("SQLite process directory ({history_count} cold rows) open={open_bytes} B/{open_elapsed:?}, page={page_bytes} B/{page_elapsed:?}");
        pages.push((opening, page, open_bytes, page_bytes));
    }
    let [(short, short_page, short_bytes, short_page_bytes), (long, long_page, long_bytes, long_page_bytes)] = pages.as_slice()
        else { panic!("expected the short and long directory reads") };
    assert_eq!(short["history"], long["history"]);
    assert_eq!(short_page, long_page);
    assert_eq!(short_page_bytes, long_page_bytes);
    // The registered row refreshes Device status on each opening. Compare its
    // fixed identity above and allow the serialized timing to have a different width.
    assert!(short_bytes.abs_diff(*long_bytes) <= 32);
    assert_eq!(short["observation_cursor"], long["observation_cursor"]);
    let cursor = short["observation_cursor"].as_str().unwrap();
    let subscribe = || engine.client
        .post(format!("{}{DIRECTORY}/updates", engine.origin))
        .bearer_auth(&owner)
        .json(&json!({"session_id":session,"observation_cursor":cursor}))
        .send();
    let mut original = subscribe().await.unwrap();
    assert_eq!(original.status(), StatusCode::OK);
    let first_frame = timeout(BUDGET, async {
        let mut bytes = Vec::new();
        loop {
            bytes.extend_from_slice(&original.chunk().await.unwrap().expect("initial directory frame"));
            if let Some(end) = bytes.windows(2).position(|pair| pair == b"\n\n") {
                break bytes[..end].to_vec();
            }
        }
    }).await.unwrap();
    assert_eq!(first_frame, b": keep-alive");
    let (status, before_settlement) = engine.request(DIRECTORY, Some(&owner), json!({
        "session_id":session,"observation_cursor":cursor,
    })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(before_settlement, json!({"entries":[],"observation_cursor":cursor}));
    drop(original);

    // Reattach with the last observed cursor after the Device settles.
    let released = Instant::now();
    fs::write(workspace.join("fixture-release"), "release").unwrap();
    let rows = timeout(BUDGET, async {
        loop {
            let content = db.prepare(
                "SELECT origin, body FROM inbox WHERE session_id = ?1 AND kind = 'background_process'
                 UNION ALL
                 SELECT json_extract(m.value, '$.payload.origin'), json_extract(m.value, '$.content')
                   FROM journal AS j, json_each(j.content, '$.messages') AS m
                  WHERE j.session_id = ?1 AND j.type = 'input.received'
                    AND json_extract(m.value, '$.kind') = 'background_process'",
            ).unwrap().query_map([session], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
                .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            if !content.is_empty() { break content; }
            sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("the Local waiter must settle the original process exit");
    assert_eq!(rows.len(), 1);
    let (origin, body) = &rows[0];
    let origin: Value = serde_json::from_str(origin).unwrap();
    assert_eq!(origin["process_id"], declaration["process_id"]);
    assert_eq!(origin["call_id"], declaration["execution_call_id"]);
    assert_eq!(origin["device_id"], ALIAS);
    assert_eq!(origin["outcome"], "completed");
    assert!(body.contains("exit code: 0"));
    assert!(body.contains("fixture-result"));
    assert!(body.contains(declaration["log_path"].as_str().unwrap()));
    assert_eq!(db.query_row("SELECT count(*) FROM background_process WHERE session_id = ?1", [session],
        |row| row.get::<_, i64>(0)).unwrap(), 0);
    let mut resumes = Vec::new();
    for history_count in [LAST, 136] {
        if history_count == 136 {
            assert_eq!(seed.execute(
                "DELETE FROM view_process_directory WHERE product_id=?1 AND session_id=?2
                   AND process_id='fixture-cold' AND start_seq BETWEEN 10001 AND 11000",
                params![OWNER, session],
            ).unwrap(), 1000);
        }
        let started = Instant::now();
        let mut resumed = subscribe().await.unwrap();
        assert_eq!(resumed.status(), StatusCode::OK);
        let (changes, bytes) = directory_event_with_size(&mut resumed, "changes").await;
        let elapsed = started.elapsed();
        let [entry] = changes["entries"].as_array().unwrap().as_slice()
            else { panic!("expected one committed process settlement") };
        assert_eq!(entry["agent_id"], MAIN);
        assert_eq!(entry["process_id"], declaration["process_id"]);
        assert_eq!(entry["call_id"], declaration["execution_call_id"]);
        assert_eq!(entry["registered"], false);
        assert_eq!(entry["state"], "completed");
        assert_ne!(changes["observation_cursor"], cursor);
        eprintln!("SQLite process directory ({history_count} cold rows) reconnect to decoded settlement={bytes} B/{elapsed:?}");
        if history_count == LAST {
            eprintln!("SQLite process release to decoded settlement={:?}", released.elapsed());
        }
        let (status, public_changes) = engine.request(DIRECTORY, Some(&owner), json!({
            "session_id":session,"observation_cursor":cursor,
        })).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(public_changes, changes);
        let current = &changes["observation_cursor"];
        let (status, consumed) = engine.request(DIRECTORY, Some(&owner), json!({
            "session_id":session,"observation_cursor":current,
        })).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(consumed, json!({"entries":[],"observation_cursor":current}));
        let (status, reopened) = engine.request(DIRECTORY, Some(&owner), json!({"session_id":session})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reopened["observation_cursor"], *current);
        assert_eq!(reopened["registered"], json!({"entries":[],"before":null}));
        assert_eq!(reopened["history"], short["history"]);
        resumes.push((changes, bytes));
    }
    assert_eq!(resumes[0], resumes[1]);
    let (status, oldest) = engine.request(DIRECTORY, Some(&owner), json!({
        "session_id":session,"before":short_page["page"]["before"],
    })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(oldest["page"]["before"].is_null());
    let entries = oldest["page"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 9);
    assert_eq!(entries.last(), Some(&resumes[0].0["entries"][0]));

    let log = engine.client.post(format!("{}/v1/sessions/processes/log", engine.origin))
        .bearer_auth(&owner).json(&json!({
            "session_id":session,"agent_id":MAIN,"process_id":declaration["process_id"],
            "call_id":declaration["execution_call_id"],"offset":0,
        })).send().await.unwrap();
    assert_eq!(log.status(), StatusCode::OK);
    let body = log.text().await.unwrap();
    let frames: Vec<_> = body.split("\n\n").filter(|frame| !frame.is_empty()).collect();
    let [output, terminal] = frames.as_slice() else { panic!("expected log and end: {body}") };
    let output: Value = serde_json::from_str(output.strip_prefix("event: log\ndata: ").unwrap()).unwrap();
    assert_eq!(output["data"], "fixture-result");
    assert_eq!(output["base_offset"], 0);
    assert_eq!(output["next_offset"], "fixture-result".len());
    assert_eq!(*terminal, "event: end\ndata: {\"reason\":\"exited\"}");
    engine.stop().await;
    model.abort();
}

#[tokio::test]
async fn new_background_start_uses_request_definition_after_old_registration_is_abandoned() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let first = root.join("first-workspace");
    let next = root.join("next-workspace");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&next).unwrap();
    let master = rand::random::<[u8; 32]>();
    let engine = Engine::start(&root, &master, Some(json!({
        "profile_dir":root.join("device-profile"),
        "device_executable":fixture_device_binary::device_binary(),
        "scope":{"operations":["file.stat","exec","process.status","process.log","process.wait"],
            "read_roots":["/"],"write_roots":["/"],"deny_roots":[],"allow_unsandboxed":false},
    }))).await;
    let owner = jwt(OWNER, &engine.product(OWNER).await, "1");
    let (status, created) = engine.request("/sessions/create", Some(&owner),
        json!({"request_id":"fixture-source", "main_agent_id":MAIN})).await;
    assert_eq!(status, StatusCode::OK);
    let session = created["session_id"].as_str().unwrap();
    let db = Connection::open_with_flags(root.join("engine.db"), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();
    let registrations = || {
        db.prepare_cached("SELECT process_id, call_id, workspace_id, device_id FROM background_process WHERE session_id = ?1")
            .unwrap().query_map([session], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?))
            }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
    };
    let mut previous = None;
    for (workspace_id, workspace, gate, call) in [
        ("first", &first, "first-release", "first-call"),
        ("next", &next, "next-release", "next-call"),
    ] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let model = tokio::spawn(serve_local_fixture_model(listener, gate, call));
        let (status, receipt) = engine.request("/sessions/inputs/submit", Some(&owner), json!({
            "session_id":session,"request_id":call,
            "input":{"kind":"message","text":"Start the isolated fixture."},
            "config":{
                "agent":{"name":MAIN,"model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
                "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                    "base_url":model_url,"max_retries":0}],
                "devices":{"list":[{"id":"build","type":"local","root":root}]},
                "workspaces":{"active":workspace_id,"list":[{"id":workspace_id,"path":workspace,"device":"build"}]},
                "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
                    "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":[]}},"rules":[]},
            },
        })).await;
        assert_eq!(status, StatusCode::OK, "{}", receipt["error"]);
        assert_eq!(receipt, json!({"status":"accepted","request_id":call}));
        let declaration = timeout(BUDGET, async {
            use rusqlite::OptionalExtension;
            loop {
                let encoded: Option<String> = db.query_row(
                    "SELECT j.content FROM journal AS j WHERE j.session_id = ?1 AND j.agent_id = ?2
                     AND j.type = 'tool.ended' AND json_extract(j.content, '$.call_id') = ?3
                     AND EXISTS (SELECT 1 FROM journal AS terminal WHERE terminal.session_id = j.session_id
                         AND terminal.agent_id = j.agent_id AND terminal.run_id = j.run_id AND terminal.type = 'run.ended')",
                    params![session, MAIN, call], |row| row.get(0),
                ).optional().unwrap();
                if let Some(encoded) = encoded {
                    break serde_json::from_str::<Value>(&encoded).unwrap();
                }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("start and terminal facts for this run");
        assert_eq!(declaration["outcome"], "completed");
        let declared = &declaration["background_process"];
        let process = declared["process_id"].as_str().unwrap();
        let execution = declared["execution_call_id"].as_str().unwrap();
        assert_eq!(registrations(), [(
            process.to_owned(), execution.to_owned(), workspace_id.to_owned(), "build".to_owned(),
        )]);
        if let Some(prior_execution) = previous.as_deref() {
            assert_ne!(execution, prior_execution);
        }
        let (status, abandoned) = engine.request(ABANDON, Some(&owner), json!({
            "session_id":session,"processes":[{"agent_id":MAIN,"process_id":process}],
        })).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(abandoned["abandoned"], json!([{"agent_id":MAIN,"process_id":process}]));
        assert!(registrations().is_empty());
        fs::write(workspace.join(gate), "release").unwrap();
        previous = Some(execution.to_owned());
        model.abort();
    }
    engine.stop().await;
}

// @scenario process-log-reread-after-end@7bd7a7e88c19e060
// @scenario process-log-archive@f5e88d2a7b5e12d1
#[tokio::test]
async fn settled_process_log_is_reread_by_the_notified_path_after_the_handle_retires() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    fs::create_dir(&workspace).unwrap();
    let master = rand::random::<[u8; 32]>();
    // `file.read` is what the Read tool needs; the process operations are what
    // the waiter needs. The command stays sandboxed with writes limited to its
    // fixture workspace.
    let engine = Engine::start(&root, &master, Some(json!({
        "profile_dir":root.join("device-profile"),
        "device_executable":fixture_device_binary::device_binary(),
        "scope":{"operations":["file.stat","file.read","exec","process.status","process.log","process.wait"],
            "read_roots":["/"],"write_roots":["/"],"deny_roots":[],"allow_unsandboxed":false},
    }))).await;
    let owner = jwt(OWNER, &engine.product(OWNER).await, "1");
    let (status, created) = engine
        .request(
            "/sessions/create",
            Some(&owner),
            json!({"request_id":"fixture-reread", "main_agent_id":MAIN}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let session = created["session_id"].as_str().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let (reads, mut read_paths) = mpsc::unbounded_channel::<(String, Duration)>();
    let model = tokio::spawn(serve_reread_fixture_model(listener, reads));
    let (status, receipt) = engine.request("/sessions/inputs/submit", Some(&owner), json!({
        "session_id":session,"request_id":"fixture-reread-input",
        "input":{"kind":"message","text":"Start the reread fixture."},
        "config":{
            "agent":{"name":MAIN,"model_policy":{"model_id":"fixture-model"},"tools":["Bash","Read"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                "base_url":model_url,"max_retries":0}],
            "devices":{"list":[{"id":ALIAS,"type":"local","root":root}]},
            "workspaces":{"active":"fixture-workspace","list":[{"id":"fixture-workspace","path":workspace,"device":ALIAS}]},
            "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
                "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":[]}},"rules":[]},
        },
    })).await;
    assert_eq!(status, StatusCode::OK, "{}", receipt["error"]);
    assert_eq!(receipt, json!({"status":"accepted","request_id":"fixture-reread-input"}));
    let db = Connection::open_with_flags(
        root.join("engine.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    db.busy_timeout(Duration::from_secs(1)).unwrap();

    // 1. The original start commits a live registration and declares its log path.
    let declaration = timeout(BUDGET, async {
        loop {
            use rusqlite::OptionalExtension;
            let content: Option<String> = db.query_row(
                "SELECT j.content FROM journal AS j JOIN background_process AS b USING (session_id, agent_id)
                 WHERE j.session_id = ?1 AND j.type = 'tool.ended'
                   AND b.process_id = json_extract(j.content, '$.background_process.process_id')",
                [session], |row| row.get(0),
            ).optional().unwrap();
            if let Some(content) = content {
                break serde_json::from_str::<Value>(&content).unwrap()["background_process"].clone();
            }
            sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("the original ToolEnded must commit a live registration");
    let declared_path = declaration["log_path"].as_str().unwrap();
    assert_eq!(
        Path::new(declared_path).parent().unwrap(),
        root.join("process-logs")
    );

    // 2. The process exits; the waiter settles, deletes the row and wakes the agent.
    fs::write(workspace.join("reread-release"), "release").unwrap();
    let rows = timeout(BUDGET, async {
        loop {
            let content = db.prepare(
                "SELECT origin, body FROM inbox WHERE session_id = ?1 AND kind = 'background_process'
                 UNION ALL
                 SELECT json_extract(m.value, '$.payload.origin'), json_extract(m.value, '$.content')
                   FROM journal AS j, json_each(j.content, '$.messages') AS m
                  WHERE j.session_id = ?1 AND j.type = 'input.received'
                    AND json_extract(m.value, '$.kind') = 'background_process'",
            ).unwrap().query_map([session], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
                .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            if !content.is_empty() { break content; }
            sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("the Local waiter must settle the original process exit");
    assert_eq!(rows.len(), 1);
    let (_, body) = &rows[0];
    assert!(body.contains("exit code: 0"), "{body}");
    assert!(body.contains("reread-result"), "{body}");
    assert!(
        body.contains(&format!("Log path: {declared_path}")),
        "{body}"
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM background_process WHERE session_id = ?1",
            [session],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0,
        "the registration must be deleted"
    );

    // 3. The woken turn rereads the log through the real Read tool, using the path
    //    exactly as the notice carried it. The fixture model holds its answer until
    //    the device's retirement window has elapsed after the settlement notice.
    //    Read goes through file.stat and file.read after the handle is eligible
    //    for retirement and the registration is deleted.
    let (reread_path, held_for) = timeout(BUDGET + Duration::from_secs(6), read_paths.recv())
        .await
        .expect("the woken turn must Read the log")
        .unwrap();
    assert!(
        held_for >= Duration::from_millis(4500),
        "the model must hold the Read until the device's retirement window has elapsed"
    );
    assert_eq!(
        reread_path, declared_path,
        "the Read must use the notified path verbatim"
    );
    let disk = fs::read(declared_path).unwrap();
    assert_eq!(
        disk, b"reread-result",
        "the on-disk log is the complete exited output"
    );

    // 4. The Read really went through the device: its own tool.ended is
    //    completed and carries the file's bytes back to the model.
    let reread = timeout(BUDGET, async {
        loop {
            use rusqlite::OptionalExtension;
            let row: Option<(String, String)> = db.query_row(
                "SELECT json_extract(j.content, '$.outcome'), json_extract(j.content, '$.message.content')
                   FROM journal AS j WHERE j.session_id = ?1 AND j.type = 'tool.ended'
                     AND json_extract(j.content, '$.call_id') = 'reread-log'",
                [session], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional().unwrap();
            if let Some(row) = row { break row; }
            sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("the woken turn's Read must commit a tool.ended");
    assert_eq!(reread.0, "completed", "{}", reread.1);
    assert!(
        reread.1.contains("reread-result"),
        "the Read must return the file's bytes: {}",
        reread.1
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM background_process WHERE session_id = ?1",
            [session],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0,
        "no registration is recreated by the reread"
    );
    engine.stop().await;
    model.abort();
}

/// Turn 1 starts the background command. When the foreground budget expires the
/// first run ends on its own and the model is asked once more before the exit
/// notice exists; that turn just closes the run with plain text. Once the
/// waiter has settled the exit the notice wakes a new turn whose conversation
/// carries `Log path: <path>`; the model then reads exactly that path through
/// the real Read tool. Before answering that turn the model first lets the
/// device's retirement window (RETIRE_AFTER = 4 s, applied on the device's
/// next process lookup) elapse, so the Read is issued against a handle the
/// device has already retired, not a live one.
async fn serve_reread_fixture_model(
    listener: TcpListener,
    reads: mpsc::UnboundedSender<(String, Duration)>,
) {
    const RETIRE_AFTER: Duration = Duration::from_secs(4);
    let mut first = true;
    let mut read = false;
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (_, _, body) = read_request(&mut socket).await;
        let item = if std::mem::replace(&mut first, false) {
            let command = "i=0; while [ ! -f reread-release ] && [ \"$i\" -lt 500 ]; do /bin/sleep .05; i=$((i+1)); done; test -f reread-release || exit 15; printf reread-result";
            let arguments = json!({"intent":"Wait for the reread fixture", "timeout_ms":1000,"command":command});
            json!({"type":"response.output_item.done","output_index":0,"item":{
                "type":"function_call","call_id":"reread-start","name":"Bash","arguments":arguments.to_string(),
            }})
        } else if let Some(path) = find_log_path(&body).filter(|_| !read) {
            read = true;
            // The notice follows the observed exit. Start the retirement
            // clock here, after that exit, regardless of how long Bash ran.
            let notified = Instant::now();
            tokio::time::sleep(RETIRE_AFTER + Duration::from_millis(500)).await;
            reads.send((path.clone(), notified.elapsed())).unwrap();
            let arguments = json!({"path": path});
            json!({"type":"response.output_item.done","output_index":0,"item":{
                "type":"function_call","call_id":"reread-log","name":"Read","arguments":arguments.to_string(),
            }})
        } else {
            json!({"type":"response.output_text.delta","delta":"Fixture done"})
        };
        let completed = json!({"type":"response.completed","response":{"status":"completed"}});
        let stream = format!("data: {item}\n\ndata: {completed}\n\n");
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{stream}",
            stream.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
    }
}

/// The first `Log path: <path>` that appears anywhere in the request body.
fn find_log_path(body: &Value) -> Option<String> {
    fn walk(value: &Value, found: &mut Option<String>) {
        if found.is_some() {
            return;
        }
        match value {
            Value::String(text) => {
                for line in text.lines() {
                    if let Some(path) = line.trim().strip_prefix("Log path: ") {
                        *found = Some(path.trim().to_owned());
                        return;
                    }
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, found)),
            Value::Object(map) => map.values().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    let mut found = None;
    walk(body, &mut found);
    found
}

async fn serve_local_fixture_model(listener: TcpListener, gate: &'static str, call: &'static str) {
    let mut first = true;
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (path, _, _) = read_request(&mut socket).await;
        assert_eq!(path, "/v1/responses");
        let item = if std::mem::replace(&mut first, false) {
            let command = format!("i=0; while [ ! -f {gate} ] && [ \"$i\" -lt 500 ]; do /bin/sleep .05; i=$((i+1)); done; test -f {gate} || exit 15; printf fixture-result");
            let arguments = json!({"intent":"Wait for the isolated fixture", "timeout_ms":1000,"command":command});
            json!({"type":"response.output_item.done","output_index":0,"item":{
                "type":"function_call","call_id":call,"name":"Bash","arguments":arguments.to_string(),
            }})
        } else {
            json!({"type":"response.output_text.delta","delta":"Fixture done"})
        };
        let completed = json!({"type":"response.completed","response":{"status":"completed"}});
        let stream = format!("data: {item}\n\ndata: {completed}\n\n");
        let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{stream}", stream.len());
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
    }
}
