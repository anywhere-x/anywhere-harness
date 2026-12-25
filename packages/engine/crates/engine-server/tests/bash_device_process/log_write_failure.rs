use super::*;

/// An unwritable request data root must fail the features that persist into it,
/// exactly where they are used, instead of silently writing somewhere else
/// (DV-20). The background process itself keeps running: its start declaration
/// publishes an empty `log_path` (not persisted) and the exit notice says the
/// path is unavailable rather than inventing one (BP-12). An image message is
/// not admitted when the image cannot be materialized (SK-11).
// @scenario device-data-root-unwritable@0dd0c380e25f81d4
// @scenario process-log-archive@2de0fbd22a10729b
#[tokio::test]
async fn unwritable_data_root_publishes_no_log_path_and_rejects_image_materialization() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let data = base.join("data-root");
    let work = base.join("work");
    fs::create_dir(&data).unwrap();
    fs::create_dir(&work).unwrap();
    // The Device runs as this user; a read-only root refuses `process-logs/` and `media/`.
    make_read_only(&data);

    // Media materialization needs the file primitives beside the process ones.
    let operations = json!([
        "file.stat", "file.write", "file.mkdir", "exec", "process.status",
        "process.log", "process.wait", "process.terminate"
    ]);
    let engine = Engine::start_with(&base, operations, None).await;
    let devices = json!({"list":[{"id":"host-ref","type":"local","root":data}]});
    let workspaces = json!({"active":"current","list":[{"id":"current","path":work,"device":"host-ref"}]});

    // 1. An image message is rejected before it is admitted: nothing is written.
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/WlkAAAAASUVORK5CYII=";
    let image_session = engine
        .post(
            "/sessions/create",
            json!({"main_agent_id":"m","request_id":"image-session"}),
        )
        .await;
    let session_id = image_session["session_id"].as_str().unwrap();
    let response = engine.client
        .post(format!("{}/sessions/inputs/submit", engine.endpoint))
        .bearer_auth(&engine.token)
        .json(&json!({"session_id":session_id,"request_id":"image-message",
            "input":{"kind":"message","text":"look at this picture",
                "images":[{"media_type":"image/png","data":PNG}]},
            "config":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
                "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                    "base_url":"http://127.0.0.1:9/v1","max_retries":0,"input_types":["text/plain","image/png"]}],
                "permission":{"preset":"workspace_default"},"devices":devices,"workspaces":workspaces
        }}))
        .send().await.unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    // The Device cannot create `media/` under a read-only root. Its filesystem
    // refusal reaches the product as `PERMISSION_DENIED`, which the Engine
    // currently maps onto the authorization-denied answer. The contract this
    // scenario proves is that the failure is explicit and nothing is written;
    // the exact code is an open question (Q pending) and is pinned only so a
    // change of mind is a visible diff.
    assert_eq!(status.as_u16(), 403, "{body}");
    assert_eq!(body["error"]["code"], "FORBIDDEN", "{body}");
    assert_eq!(body["error"]["message"], "Device authorization was denied", "{body}");
    assert!(!body.to_string().contains(PNG), "{body}");
    let db = open_db(&base);
    let admitted = |db: &Connection| -> i64 {
        db.query_row(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'input.received'",
            [session_id],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(
        admitted(&db),
        0,
        "a rejected image message must not be admitted into the journal"
    );

    // 2. A background command keeps running with its data root unwritable.
    let model = Model::start(vec![("unwritable", json!({"timeout_ms":1000,
        "command":": > started-marker; printf 'started\\n'; while [ ! -f release ]; do /bin/sleep .05; done; printf 'finished\\n'"}))]).await;
    let session = engine
        .post(
            "/sessions/create",
            json!({"main_agent_id":"m","request_id":"unwritable-session"}),
        )
        .await;
    let session = session["session_id"].as_str().unwrap();
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":"unwritable-message",
                "input":{"kind":"message","text":"Run the fixture command."},"config":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
                "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                    "base_url":model.endpoint,"max_retries":0}],
                "devices":devices,"workspaces":workspaces,
                "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
                    "paths":{"write":{"allow":["{workspace}"]}}}
        }}))
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"unwritable-message"}));
    let ended = until(|| {
        endings(&db).into_iter().find(|row| row["call_id"] == "unwritable")
    }).await;
    let process = &ended["background_process"];
    assert_eq!(ended["outcome"], "completed", "{ended}");
    assert_eq!(process["reason"], "budget", "{process}");
    let process_id = process["process_id"].as_str().unwrap();
    assert!(
        process["log_path"].as_str() == Some(""),
        "an unpersisted log is declared by an empty path, not a guessed one: {process}"
    );
    let content = ended["message"]["content"].as_str().unwrap();
    assert!(content.contains("Foreground budget expired. The command moved to the background."));
    assert!(
        content.lines().any(|line| line == format!("Process ID {process_id}")),
        "{content}"
    );
    assert!(
        !content.contains("Log path"),
        "no path may be published for a log that was never persisted: {content}"
    );
    until(|| {
        (work.join("started-marker").try_exists().unwrap()).then_some(())
    })
    .await;
    assert!(
        fs::read_dir(&data).unwrap().next().is_none(),
        "the read-only data root must stay empty"
    );

    // 3. The process still runs to its exit and the notice still arrives.
    fs::write(work.join("release"), b"go").unwrap();
    let body = exit_notice(&db, session).await;
    assert!(body.contains("Process completed (exit code: 0)."), "{body}");
    assert!(body.contains("Log path: (unavailable)"), "{body}");
    assert!(
        body.ends_with("started\nfinished\n"),
        "the summary comes from the Device's in-memory window, not from a file: {body}"
    );

    // 4. Nothing was silently written somewhere else.
    for root in [&data, &work, &base] {
        for name in ["process-logs", "media"] {
            assert!(
                !root.join(name).try_exists().unwrap(),
                "{} must not be created under {}",
                name,
                root.display()
            );
        }
    }
    engine.stop().await;
}

/// After the published log file is changed by something other than the Device,
/// the Device stops appending to it without reopening by path, and the process,
/// the original-stream coordinates and the exit notice are unaffected (BP-12, BP-09).
// @scenario process-log-externally-changed@54d101dddec24878
// @scenario process-log-rewrite-io-error@741291162ed4b395
#[tokio::test]
async fn externally_changed_log_file_is_abandoned_while_the_process_and_notice_continue() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let data = base.join("data-root");
    let work = base.join("work");
    fs::create_dir(&data).unwrap();
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&base, true).await;
    let model = Model::start(vec![("changed", json!({"timeout_ms":1000,
        "command":"printf 'head-output\\n'; while [ ! -f release ]; do /bin/sleep .05; done; printf 'tail-output\\n'"}))]).await;
    let devices = json!({"list":[{"id":"host-ref","type":"local","root":data}]});
    let workspaces = json!({"active":"current","list":[{"id":"current","path":work,"device":"host-ref"}]});
    let session = engine
        .post(
            "/sessions/create",
            json!({"main_agent_id":"m","request_id":"changed-session"}),
        )
        .await;
    let session = session["session_id"].as_str().unwrap();
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":"changed-message",
                "input":{"kind":"message","text":"Run the fixture command."},"config":{
                "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
                "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
                    "base_url":model.endpoint,"max_retries":0}],
                "devices":devices,"workspaces":workspaces,
                "permission":{"presence":"unattended","attitude":"proceed","description":"Fixture sandbox",
                    "paths":{"write":{"allow":["{workspace}"]}}}
        }}))
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"changed-message"}));
    let db = open_db(&base);
    let ended = until(|| {
        endings(&db).into_iter().find(|row| row["call_id"] == "changed")
    }).await;
    let process = &ended["background_process"];
    let process_id = process["process_id"].as_str().unwrap();
    let path = Path::new(process["log_path"].as_str().expect("a writable root publishes a log path"));
    assert_eq!(path.parent(), Some(data.join("process-logs").as_path()));
    until(|| (fs::read_to_string(path).unwrap_or_default() == "head-output\n").then_some(())).await;

    // The published file is rewritten by someone other than the Device.
    let external = b"not-from-the-process\n";
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_len(0).unwrap();
    std::io::Write::write_all(&mut file, external).unwrap();
    drop(file);

    fs::write(work.join("release"), b"go").unwrap();
    let body = exit_notice(&db, session).await;
    assert!(body.contains("Process completed (exit code: 0)."), "{body}");
    assert!(body.contains(&format!("Log path: {}", path.display())), "{body}");
    assert!(
        body.ends_with("head-output\ntail-output\n"),
        "the notice summarizes the original stream, not the changed file: {body}"
    );

    // The Device did not append the tail to the changed file, did not truncate
    // the external bytes away and did not reopen the path.
    let disk = fs::read(path).unwrap();
    assert_eq!(disk, external, "the tail output must not be appended after the external change");
    // The live window still serves the original stream by original coordinates,
    // and the stream closes normally: the file change did not disturb the process.
    let log_url = format!("{}/v1/sessions/processes/log", engine.endpoint);
    let response = engine.client.post(log_url).bearer_auth(&engine.token)
        .json(&json!({"session_id":session,"agent_id":"m","process_id":process_id,"call_id":"changed","offset":0}))
        .send().await.unwrap().error_for_status().unwrap();
    let frames = sse_frames(response, 2).await;
    assert_eq!(
        frames,
        vec![
            ("log".to_owned(), json!({"data":"head-output\ntail-output\n","base_offset":0,
                "next_offset":"head-output\ntail-output\n".len()})),
            ("end".to_owned(), json!({"reason":"exited"})),
        ],
        "the stream must be served from the original in-memory window and close normally"
    );
    engine.stop().await;
}

/// Read the first `count` complete SSE frames (`event:` + `data:`) from a response body.
async fn sse_frames(response: reqwest::Response, count: usize) -> Vec<(String, Value)> {
    use futures_util::StreamExt;
    let mut bytes = response.bytes_stream().boxed();
    let mut pending = Vec::new();
    let mut frames = Vec::with_capacity(count);
    timeout(DEADLINE, async {
        while frames.len() < count {
            if let Some(end) = pending.windows(2).position(|window| window == b"\n\n") {
                let frame = pending.drain(..end + 2).collect::<Vec<_>>();
                let text = String::from_utf8(frame).unwrap();
                let kind = text
                    .lines()
                    .find_map(|line| line.strip_prefix("event: "))
                    .unwrap_or_default()
                    .to_owned();
                let data = text
                    .lines()
                    .find_map(|line| line.strip_prefix("data: "))
                    .expect("an SSE frame carries data");
                frames.push((kind, serde_json::from_str(data).unwrap()));
                continue;
            }
            let chunk = bytes.next().await.expect("log stream ended early").unwrap();
            pending.extend_from_slice(&chunk);
        }
        frames
    })
    .await
    .expect("the expected log frames within the deadline")
}

fn make_read_only(directory: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(directory, fs::Permissions::from_mode(0o500)).unwrap();
    }
    #[cfg(not(unix))]
    {
        let _ = directory;
    }
}

/// The one background exit notice addressed to this session, from either the
/// inbox (not yet consumed) or the consumed journal.
async fn exit_notice(db: &Connection, session: &str) -> String {
    until(|| {
        let sql = "SELECT origin, body FROM inbox WHERE session_id = ?1 AND kind = 'background_process'
             UNION ALL
             SELECT json_extract(m.value, '$.payload.origin'), json_extract(m.value, '$.content')
               FROM journal AS j, json_each(j.content, '$.messages') AS m
              WHERE j.session_id = ?1 AND j.type = 'input.received'
                AND json_extract(m.value, '$.kind') = 'background_process'";
        let rows: Vec<(String, String)> = db.prepare(sql).unwrap()
            .query_map([session], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .unwrap().collect::<rusqlite::Result<_>>().unwrap();
        (!rows.is_empty()).then(|| rows[0].1.clone())
    }).await
}
