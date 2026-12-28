use super::*;

const FIRST_DEVICE: &str = "fixture-downloads-first";
const SECOND_DEVICE: &str = "fixture-downloads-second";

async fn request_write(model: &mut Model, destination: &Path) {
    write_with_id(model, CALL, destination).await;
}

async fn write_with_id(model: &mut Model, call_id: &str, destination: &Path) {
    request_tool(
        model,
        call_id,
        "Write",
        json!({"path": destination, "content": APPROVED_CONTENT}),
    )
    .await;
}

async fn request_tool(model: &mut Model, call_id: &str, name: &str, arguments: Value) {
    model
        .answer(
            "response.output_item.done",
            json!({"output_index":0,"item":{
                "type":"function_call","call_id":call_id,"name":name,
                "arguments":arguments.to_string(),
            }}),
        )
        .await;
}

// @scenario device-directory-permissions@5fdd7c11e812614b
#[tokio::test]
async fn named_device_directories_scope_writes_and_freeze_approval_facts() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let first_workspace = root.join("first workspace");
    let second_workspace = root.join("second workspace");
    let first_downloads = root.join("first redirected downloads");
    let second_downloads = root.join("second redirected downloads");
    for directory in [
        &first_workspace,
        &second_workspace,
        &first_downloads,
        &second_downloads,
    ] {
        fs::create_dir(directory).unwrap();
    }
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = root.join("credential.sha256");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&credential)
        .unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    let profile = root.join("run-profile.json");
    let mut profile_file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&profile)
        .unwrap();
    write!(
        profile_file,
        "{}",
        json!({"allow_unsandboxed":false,"stdio_cwd":first_workspace}),
    )
    .unwrap();
    drop(profile_file);
    let first = Device::start_named(&first_workspace, &credential, FIRST_DEVICE, Some(&profile)).await;
    let second = Device::start_named(&second_workspace, &credential, SECOND_DEVICE, None).await;
    let first_relay = Relay::start(&first).await;
    let second_relay = Relay::start(&second).await;
    *first_relay.state.downloads.lock().unwrap() =
        Some(DownloadDirectory::Available(first_downloads.clone()));
    *second_relay.state.downloads.lock().unwrap() =
        Some(DownloadDirectory::Available(second_downloads.clone()));
    let tls = tls::LoopbackTls::start(&root, &first_relay.origin, &second_relay.origin).await;
    let engine = Engine::start(&root).await;
    let mut model = Model::start().await;
    let sealed = encrypt(&engine.transport, token.as_str());
    let mut config = json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Write"]},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture","base_url":model.origin,
            "timeout_s":30,"max_retries":0}],
        "devices":{"list":[
            {"id":"first","device_id":FIRST_DEVICE,"type":"http","root":first_workspace,
                "base_url":tls.origin,"tls_ca_pem":tls.ca_pem,"token":sealed},
            {"id":"second","device_id":SECOND_DEVICE,"type":"http","root":second_workspace,
                "base_url":tls.replacement,"tls_ca_pem":tls.ca_pem,"token":sealed}
        ]},
        "workspaces":{"active":"first-space","list":[
            {"id":"first-space","device":"first","path":first_workspace},
            {"id":"second-space","device":"second","path":second_workspace}
        ]},
        "permission":{"presence":"unattended","attitude":"cautious","description":"Fixture directory scope",
            "rules":[],"paths":{"write":{"allow":["{workspace}"]}},
            "device_paths":{"first":{"write":{"allow":["{workspace}","{downloads}"],"deny":[]},"read":{"deny":[]}}}},
    });

    let first_target = first_downloads.join("first.txt");
    let session = engine.new_run("downloads-first", &config).await;
    request_write(&mut model, &first_target).await;
    model.finish().await;
    let rows = engine.wait_for(&session, "run.ended", false).await;
    assert_eq!(fact(&rows, "tool.ended").content["outcome"], "completed");
    assert_eq!(
        fact(&rows, "tool.ended").content["file_change"]["device_id"],
        FIRST_DEVICE
    );
    assert_eq!(fs::read_to_string(&first_target).unwrap(), APPROVED_CONTENT);
    assert_eq!(
        first_relay
            .take()
            .iter()
            .filter(|seen| seen.operation == "file.write")
            .count(),
        1
    );
    assert!(second_relay.take().is_empty());

    check_download_copies(
        &engine,
        &config,
        (&first_relay, &first_downloads),
        (&second_relay, &second_downloads),
    )
    .await;
    check_download_sandbox(
        &engine,
        &config,
        &first_relay,
        &first_workspace,
        &first_downloads,
    )
    .await;
    assert!(second_relay.take().is_empty());

    let source = first_workspace.join("src");
    let denied_directory = source.join("protected");
    fs::create_dir_all(&denied_directory).unwrap();
    let mut parent_model = Model::start_for("DispatchSubagent").await;
    let mut child_config = config.clone();
    child_config["agent"]["model_policy"]["model_id"] = json!("directory-parent");
    child_config["agent"]["tools"] = json!(["DispatchSubagent"]);
    child_config["models"].as_array_mut().unwrap().push(json!({
        "id":"directory-parent","provider":"openai-responses","name":"directory-parent",
        "base_url":parent_model.origin,"timeout_s":30,"max_retries":0,
    }));
    child_config["permission"]["device_paths"]["first"]["write"]["deny"] =
        json!(["{workspace}/src/protected"]);
    child_config["subagents"] = json!([{
        "name":"scoped-writer","description":"Check the assigned source directory",
        "tools":["Write"],"model_policy":{"model_id":"fixture"},
        "permission":{"description":"Write only under the source directory",
            "paths":{"write":{"allow":["{workspace}/src"]}}},
    }]);
    let session = engine.new_run("child-downloads-scope", &child_config).await;
    parent_model.answer("response.output_item.done", json!({"output_index":0,"item":{
        "type":"function_call","call_id":"scoped-child","name":"DispatchSubagent",
        "arguments":json!({"template":"scoped-writer","task_title":"Check write scope","task":"Try three fixture files"}).to_string(),
    }})).await;
    parent_model.finish().await;
    let child = anywhere_engine_store::store::child_agent_id_for(&session, "scoped-child").unwrap();
    let child_allowed = source.join("allowed.txt");
    let child_download = first_downloads.join("child-download.txt");
    let child_denied = denied_directory.join("denied.txt");
    write_with_id(&mut model, "child-allowed", &child_allowed).await;
    write_with_id(&mut model, "child-download", &child_download).await;
    write_with_id(&mut model, "child-parent-denial", &child_denied).await;
    model.finish().await;
    let child_rows = timeout(WAIT, async {
        loop {
            let rows = engine.agent_journal(&session, &child);
            if rows.iter().any(|row| row.kind == "run.ended") {
                break rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    let outcome = |call_id: &str| {
        &child_rows.iter().find(|row| {
            row.kind == "tool.ended" && row.content["call_id"] == call_id
        }).unwrap().content["outcome"]
    };
    assert_eq!(outcome("child-allowed"), "completed");
    assert_eq!(outcome("child-download"), "denied");
    assert_eq!(outcome("child-parent-denial"), "denied");
    assert_eq!(fs::read_to_string(&child_allowed).unwrap(), APPROVED_CONTENT);
    assert!(!child_download.exists());
    assert!(!child_denied.exists());
    assert_eq!(first_relay.take().iter().filter(|call| call.operation == "file.write").count(), 1);
    assert!(second_relay.take().is_empty());
    parent_model.finish().await;

    config["workspaces"]["active"] = json!("second-space");
    let second_target = second_downloads.join("second.txt");
    assert_denied_write(
        &engine,
        &mut model,
        "downloads-second",
        &config,
        &second_target,
        "path",
    )
    .await;
    assert!(first_relay.take().is_empty());
    assert_probed_without_writing(&second_relay);

    config["workspaces"]["active"] = json!("first-space");
    *first_relay.state.downloads.lock().unwrap() = Some(DownloadDirectory::Missing);
    let missing_allow_target = first_downloads.join("missing-allow.txt");
    assert_denied_write(
        &engine,
        &mut model,
        "downloads-missing-allow",
        &config,
        &missing_allow_target,
        "path",
    )
    .await;
    assert_probed_without_writing(&first_relay);

    config["permission"]["device_paths"]["first"]["write"]["deny"] = json!(["{downloads}"]);
    let missing_deny_target = first_workspace.join("missing-deny.txt");
    assert_denied_write(
        &engine,
        &mut model,
        "downloads-missing-deny",
        &config,
        &missing_deny_target,
        "tool_config",
    )
    .await;
    assert_probed_without_writing(&first_relay);

    *first_relay.state.downloads.lock().unwrap() =
        Some(DownloadDirectory::Available(first_downloads.clone()));
    config["permission"]["presence"] = json!("attended");
    config["permission"]["rules"] = json!([{"tools":"Write","decision":"ask"}]);
    config["permission"]["device_paths"]["first"]["write"]["allow"] = json!(["*"]);
    let approved_target = second_downloads.join("approved.txt");
    let session = engine
        .new_run("downloads-change-while-parked", &config)
        .await;
    request_write(&mut model, &approved_target).await;
    let rows = parked(&engine, &session).await;
    let approval = &fact(&rows, "approval.started").content;
    let snapshot = &approval["action"]["device_directories"]["first"];
    assert_eq!(snapshot["identity"]["device_id"], FIRST_DEVICE);
    assert_eq!(snapshot["identity"]["runtime_instance_id"], first.runtime);
    assert_eq!(
        snapshot["directories"]["downloads"],
        json!({"status":"available","path":first_downloads})
    );
    assert_eq!(
        approval["action"]["resolved_file"]["resolved_path"],
        json!(approved_target)
    );
    assert_probed_without_writing(&first_relay);
    assert!(!approved_target.exists());

    // A fresh call would be denied by the same declared policy after this change.
    *first_relay.state.downloads.lock().unwrap() =
        Some(DownloadDirectory::Available(second_downloads.clone()));
    let block_id = block(&rows);
    let (status, receipt) = engine
        .respond_to_approval(&session, block_id, "approved")
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt, json!({"status":"recorded","block_id":block_id}));
    model.finish().await;
    let rows = engine.wait_for(&session, "run.ended", false).await;
    let dispatched = &fact(&rows, "tool.dispatched").content;
    assert_eq!(
        dispatched,
        &json!({"call_id":approval["call_id"],"block_id":block_id})
    );
    assert_eq!(fact(&rows, "tool.ended").content["outcome"], "completed");
    assert_eq!(
        fs::read_to_string(&approved_target).unwrap(),
        APPROVED_CONTENT
    );
    let calls = first_relay.take();
    for operation in ["capabilities", "file.write"] {
        let matching: Vec<_> = calls
            .iter()
            .filter(|seen| seen.operation == operation)
            .collect();
        assert_eq!(matching.len(), 1, "{operation}: {calls:?}");
        assert_eq!(matching[0].runtime.as_deref(), Some(first.runtime.as_str()));
    }
    let now_denied = second_downloads.join("now-denied.txt");
    assert_denied_write(
        &engine,
        &mut model,
        "downloads-after-update",
        &config,
        &now_denied,
        "path",
    )
    .await;
    assert_probed_without_writing(&first_relay);
    assert!(second_relay.take().is_empty());

    engine.stop().await;
    tls.stop().await;
    first.stop().await;
    second.stop().await;
}

async fn check_download_copies(
    engine: &Engine,
    config: &Value,
    (first, first_downloads): (&Relay, &Path),
    (second, second_downloads): (&Relay, &Path),
) {
    let mut model = Model::start_for("CopyFile").await;
    let mut config = config.clone();
    config["agent"]["tools"] = json!(["CopyFile"]);
    config["models"][0]["base_url"] = json!(model.origin);

    let second_source = second_downloads.join("source.txt");
    fs::write(&second_source, APPROVED_CONTENT).unwrap();
    let first_copy = first_downloads.join("copy.txt");
    let second_copy = second_downloads.join("copy.txt");
    let denied_source = first_downloads.join("denied-source.txt");
    let locator = |device: &str, path: &Path| {
        format!("file://{device}{}", path.display().to_string().replace(' ', "%20"))
    };

    for (call, from, to, destination, outcome) in [
        (
            "copy-to-authorized-downloads",
            locator("second", &second_source),
            locator("first", &first_copy),
            first_copy.as_path(),
            "completed",
        ),
        (
            "copy-to-ungranted-downloads",
            locator("first", &first_copy),
            locator("second", &second_copy),
            second_copy.as_path(),
            "denied",
        ),
        (
            "copy-from-denied-downloads",
            locator("second", &second_source),
            locator("first", &denied_source),
            denied_source.as_path(),
            "denied",
        ),
    ] {
        if call == "copy-from-denied-downloads" {
            config["permission"]["device_paths"]["second"] = json!({
                "write":{"allow":["{workspace}"],"deny":[]},"read":{"deny":["{downloads}"]},
            });
        }
        let session = engine.new_run(call, &config).await;
        request_tool(&mut model, call, "CopyFile", json!({"source_path":from,"target_path":to})).await;
        model.finish().await;
        let rows = engine.wait_for(&session, "run.ended", false).await;
        let result = &fact(&rows, "tool.ended").content;
        assert_eq!(result["outcome"], outcome, "{call}: {result}");
        if outcome == "completed" {
            assert_eq!(fs::read_to_string(destination).unwrap(), APPROVED_CONTENT);
            assert_eq!(result["file_change"]["device_id"], "first");
            assert_eq!(result["file_change"]["path"], json!(destination));
            assert_eq!(first.take().iter().filter(|seen| seen.operation == "file.write:begin").count(), 1,
                "{call}: one chunked append to the authorized target");
            assert_eq!(second.take().iter().filter(|seen| seen.operation == "file.read").count(), 1);
        } else {
            assert!(!destination.exists());
            assert!(rows.iter().all(|row| row.kind != "tool.dispatched"));
            if call == "copy-from-denied-downloads" {
                assert_eq!(result["deny_basis"]["source"], "path");
            }
            assert_probed_without_writing(first);
            assert_probed_without_writing(second);
        }
    }
}

async fn check_download_sandbox(
    engine: &Engine,
    config: &Value,
    relay: &Relay,
    workspace: &Path,
    downloads: &Path,
) {
    let mut model = Model::start_for("Bash").await;
    let mut config = config.clone();
    config["agent"]["tools"] = json!(["Bash"]);
    config["models"][0]["base_url"] = json!(model.origin);
    let call = "bash-with-downloads-sandbox";
    let marker = downloads.join("bash-marker.txt");
    let command = format!("printf 'sandbox marker' > '{}'", marker.display());
    let session = engine.new_run(call, &config).await;
    request_tool(&mut model, call, "Bash", json!({"command":command})).await;
    model.finish().await;
    let rows = engine.wait_for(&session, "run.ended", false).await;

    let mut writable = [workspace, downloads];
    writable.sort_unstable();
    let dispatch = &fact(&rows, "tool.dispatched").content;
    assert_eq!(dispatch["bash_execution"], json!({
        "device_id":"first", "stable_device_id":FIRST_DEVICE, "cwd":workspace,
        "sandbox_paths":{"writable":writable,"write_denied":[],"read_denied":[]},
    }));
    let policy = relay.state.exec_policy.lock().unwrap().take().unwrap();
    assert_eq!(policy, json!({
        "apply_sandbox":true, "outside_sandbox":false,
        "sandbox_paths":dispatch["bash_execution"]["sandbox_paths"],
    }));
    let probe = relay.state.sandbox_probe.lock().unwrap().take().unwrap();
    let log = relay.take();
    assert_eq!(log.iter().filter(|entry| entry.operation == "exec").count(), 1);
    let result = &fact(&rows, "tool.ended").content;
    match probe.as_str() {
        "seatbelt" | "bubblewrap" => {
            assert_eq!(result["outcome"], "completed", "{result}");
            assert_eq!(fs::read_to_string(marker).unwrap(), "sandbox marker");
        }
        "none" => {
            assert_eq!(result["outcome"], "failed", "{result}");
            assert_eq!(result["message"]["metadata"]["code"], "DEVICE_UNSUPPORTED");
            assert!(!marker.exists());
        }
        _ => panic!("unexpected Device sandbox mechanism {probe}"),
    }
}

async fn assert_denied_write(
    engine: &Engine,
    model: &mut Model,
    request: &str,
    config: &Value,
    target: &Path,
    source: &str,
) {
    let session = engine.new_run(request, config).await;
    request_write(model, target).await;
    model.finish().await;
    let rows = engine.wait_for(&session, "run.ended", false).await;
    let result = &fact(&rows, "tool.ended").content;
    assert_eq!(result["outcome"], "denied", "{request}: {result}");
    assert_eq!(
        result["deny_basis"]["source"], source,
        "{request}: {result}"
    );
    assert!(
        rows.iter()
            .all(|row| !matches!(row.kind.as_str(), "approval.started" | "tool.dispatched"))
    );
    assert!(!target.exists());
}

fn assert_probed_without_writing(relay: &Relay) {
    let calls = relay.take();
    let operations = observed(&calls);
    assert!(operations.contains(&"capabilities"), "{calls:?}");
    assert!(
        operations
            .iter()
            .all(|op| matches!(*op, "identity" | "capabilities" | "file.stat")),
        "{calls:?}"
    );
}
