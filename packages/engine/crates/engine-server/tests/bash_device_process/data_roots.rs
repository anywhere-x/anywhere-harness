use super::*;

// @scenario device-entry-data-roots@c967a9681767347c
// @scenario process-log-archive@2de0fbd22a10729b
// @scenario sandbox-bare-and-workspace@5a4bc0abf5ee6296
// @scenario workspace-message-config@e6d3f749024d905a
// @scenario device-selection-edges@545a66fc5b0e86fd
#[tokio::test]
async fn device_entries_publish_logs_under_their_own_roots_in_one_runtime() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let data_a = base.join("data-a");
    let data_b = base.join("data-b");
    let work_a = base.join("work-a");
    let work_b = base.join("work-b");
    for path in [&data_a, &data_b, &work_a, &work_b] {
        fs::create_dir(path).unwrap();
    }
    fs::write(work_a.join("alpha-workspace"), b"").unwrap();
    fs::write(work_b.join("bravo-workspace"), b"").unwrap();

    // The Engine starts one real local Device. Neither request data root is in its bootstrap.
    let engine = Engine::start(&base, true).await;
    let request = |label| {
        json!({"command":format!("test -f {label}-workspace || exit 11; \
            printf '{label} started\\n'; \
            i=0; while [ ! -f release ] && [ \"$i\" -lt 1000 ]; do /bin/sleep .05; i=$((i+1)); done; \
            test -f release || exit 12; printf '{label} finished\\n' >&2"),
            "timeout_ms":1000})
    };
    let model_a = Model::start(vec![("run-a", request("alpha"))]).await;
    let model_b = Model::start(vec![("run-b", request("bravo"))]).await;
    let models = |model: &Model| json!([{
        "id":"fixture-model","name":"fixture-model","provider":"openai-responses",
        "base_url":model.endpoint,"max_retries":0
    }]);
    let session = engine
        .post(
            "/sessions/create",
            json!({"main_agent_id":"m","request_id":"root-session"}),
        )
        .await;
    let config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
        "models":models(&model_a),
        "devices":{"list":[
            {"id":"device-a","type":"local","root":data_a},
            {"id":"device-b","type":"local","root":data_b}
        ]},
        "workspaces":{"active":"space-a","list":[
            {"id":"space-a","path":work_a,"device":"device-a"},
            {"id":"space-b","path":work_b,"device":"device-b"}
        ]},
        "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
            "paths":{"write":{"allow":["{workspace}"]}}}
    });
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session["session_id"],"request_id":"root-message",
                "input":{"kind":"message","text":"Run the fixture commands in the two workspaces."},"config":config}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"root-message"}));

    let db = open_db(&base);
    until(|| {
        db.query_row(
            "SELECT 1 FROM journal WHERE session_id=?1 AND type='run.ended'",
            [session["session_id"].as_str().unwrap()],
            |row| row.get::<_, i64>(0),
        ).optional().unwrap()
    }).await;
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session["session_id"],"request_id":"root-next-message",
                "input":{"kind":"message","text":"Run the fixture command in the second workspace."},
                "config_patch":{"workspaces":{"active":"space-b"},"models":models(&model_b)}}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"root-next-message"}));

    let rows = until(|| {
        let rows = endings(&db);
        (rows.len() >= 2).then_some(rows)
    })
    .await;
    let [run_a, run_b] = rows.as_slice() else {
        panic!("expected the two Bash tool results: {rows:?}");
    };

    let cases = [
        (
            run_a, "run-a", "device-a", "space-a", &data_a, &work_a, "alpha",
        ),
        (
            run_b, "run-b", "device-b", "space-b", &data_b, &work_b, "bravo",
        ),
    ];
    for (row, call, device, space, root, _, label) in &cases {
        assert_eq!(row["call_id"], *call);
        assert_eq!(row["outcome"], "completed", "{row}");
        let process = &row["background_process"];
        assert_eq!(process["reason"], "budget", "{row}");
        assert_eq!(process["device_id"], *device);
        assert_eq!(process["workspace"], *space);
        let path = Path::new(process["log_path"].as_str().expect("published log path"));
        let log_dir = root.join("process-logs");
        assert!(path.is_absolute());
        assert_eq!(path.parent(), Some(log_dir.as_path()), "{device}");
        let initial = format!("{label} started\n");
        until(|| (fs::read_to_string(path).ok().as_deref() == Some(initial.as_str())).then_some(())).await;
    }
    for (_, _, _, _, _, work, _) in &cases {
        fs::write(work.join("release"), b"").unwrap();
    }
    for (row, _, device, _, root, work, label) in cases {
        let path = Path::new(row["background_process"]["log_path"].as_str().unwrap());
        let log_dir = root.join("process-logs");
        let output = format!("{label} started\n{label} finished\n");
        until(|| (fs::read_to_string(path).unwrap() == output).then_some(())).await;
        let published: Vec<_> = fs::read_dir(log_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(published, [path], "only {device}'s log belongs here");
        assert!(!work.join("process-logs").try_exists().unwrap());
    }
    for key in ["stable_device_id", "runtime_instance_id"] {
        let first = &run_a["background_process"][key];
        let second = &run_b["background_process"][key];
        assert!(first.as_str().is_some_and(|id| !id.is_empty()), "{key}");
        assert_eq!(first, second, "same authenticated Device: {key}");
    }
    let session_id = session["session_id"].as_str().unwrap();
    until(|| {
        let settled: bool = db.query_row(
            "SELECT (SELECT count(*) FROM journal AS launched
                     WHERE launched.session_id=?1 AND launched.type='tool.ended'
                       AND launched.call_id IN ('run-a', 'run-b')
                       AND EXISTS (SELECT 1 FROM journal AS terminal
                                   WHERE terminal.product_id=launched.product_id
                                     AND terminal.session_id=launched.session_id
                                     AND terminal.agent_id=launched.agent_id
                                     AND terminal.run_id=launched.run_id AND terminal.type='run.ended')) = 2
                AND NOT EXISTS (SELECT 1 FROM background_process WHERE session_id=?1)
                AND NOT EXISTS (SELECT 1 FROM inbox WHERE session_id=?1)
                AND NOT EXISTS (SELECT 1 FROM view_agent WHERE session_id=?1 AND status<>'idle')",
            [session_id], |row| row.get(0),
        ).unwrap();
        settled.then_some(())
    }).await;
    // The completion waiter uses each registration's workspace to resolve
    // its original Device. Drop the first workspace after settling its Run.
    let receipt = engine.post("/sessions/inputs/submit", json!({
        "session_id":session_id,"request_id":"remove-space-a",
        "input":{"kind":"config_update"},
        "config_patch":{"workspaces":{"list":[
            {"id":"space-b","path":work_b,"device":"device-b"}
        ]}},
    })).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"remove-space-a"}));
    until(|| db.query_row(
        "SELECT 1 FROM view_agent WHERE session_id=?1 AND agent_id='m' AND config_request_id='remove-space-a'",
        [session_id], |row| row.get::<_, i64>(0),
    ).optional().unwrap()).await;
    let token = engine.token.clone();
    engine.stop().await;

    let restarted = Engine::start_with(
        &base, json!(["file.stat", "exec"]), Some(token),
    ).await;
    let opening = restarted.post("/sessions/timeline/read", json!({"session_id":session_id})).await;
    let uri = anywhere_engine_store::resource_locator::device_file_uri("device-b", work_b.to_str().unwrap()).unwrap();
    assert_eq!(opening["snapshot"]["agents"][0]["workspace"], json!({
        "id":"space-b", "cwd":work_b, "cwd_uri":uri,
        "list":[{"id":"space-b","cwd":work_b,"device":"device-b","root_uri":uri,"cwd_uri":uri}],
    }));
    let probe = Model::start(vec![("after-restart", json!({
        "command":"cat bravo-workspace",
    }))]).await;
    fs::write(work_b.join("bravo-workspace"), b"restored workspace").unwrap();
    let receipt = restarted.post("/sessions/inputs/submit", json!({
        "session_id":session_id, "request_id":"after-restart",
        "input":{"kind":"message","text":"Read the marker from the current workspace."},
        "config_patch":{"models":models(&probe)},
    })).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"after-restart"}));
    let output = until(|| endings(&db).into_iter().find(|row| row["call_id"] == "after-restart"))
        .await;
    assert_eq!(output["outcome"], "completed", "{output}");
    assert!(output["message"]["content"].as_str().unwrap().contains("restored workspace"));
    restarted.stop().await;
}

#[tokio::test]
async fn sandbox_writes_to_both_declared_roots_on_the_selected_device() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let a = root.join("a");
    let b = root.join("b");
    let c = root.join("c");
    let d = root.join("d");
    for path in [&a, &b, &c, &d] {
        fs::create_dir(path).unwrap();
    }
    let engine = Engine::start(&root, true).await;
    let model = Model::start(vec![("two-roots", json!({
        "command": "printf first > first.txt && printf second > ../b/second.txt",
    }))]).await;
    let session = engine.post("/sessions/create", json!({"main_agent_id":"m","request_id":"union-session"})).await;
    let receipt = engine.post("/sessions/inputs/submit", json!({
        "session_id":session["session_id"],"request_id":"union-message",
        "input":{"kind":"message","text":"Write two fixture files."},
        "config":{
            "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
            "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses","base_url":model.endpoint,"max_retries":0}],
            "devices":{"list":[{"id":"first","type":"local","root":root},{"id":"second","type":"local","root":root}]},
            "workspaces":{"active":"a","list":[
                {"id":"a","device":"first","path":a},{"id":"b","device":"first","path":b},
                {"id":"c","device":"second","path":c},{"id":"d","device":"second","path":d}]},
            "permission":{"preset":"workspace_auto","paths":{"write":{"allow":["{workspace}"]}},
                "description":"Fixture with only project roots writable"}
        }
    })).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"union-message"}));
    let db = open_db(&root);
    let result = until(|| endings(&db).into_iter().find(|row| row["call_id"]=="two-roots")).await;
    assert_eq!(result["outcome"], "completed", "{result}");
    assert_eq!(fs::read_to_string(a.join("first.txt")).unwrap(), "first");
    assert_eq!(fs::read_to_string(b.join("second.txt")).unwrap(), "second");
    engine.stop().await;
}
