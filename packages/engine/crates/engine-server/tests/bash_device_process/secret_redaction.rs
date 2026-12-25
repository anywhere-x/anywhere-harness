//! CF-29: declared-secret plaintext is removed at the tool-return boundary. These run the
//! real Engine + local Rust Device with a master keyring, declare an encrypted `exec.env`
//! value, and assert the secret never reaches the model, the journal, the live stream, the
//! background notification, or a file read back — while the device process still gets it.

use super::*;

/// Whether any string anywhere in a decoded JSON value contains `needle`.
fn holds(value: &Value, needle: &str) -> bool {
    match value {
        Value::String(found) => found.contains(needle),
        Value::Array(items) => items.iter().any(|item| holds(item, needle)),
        Value::Object(fields) => fields.values().any(|field| holds(field, needle)),
        _ => false,
    }
}

// @scenario secret-output-redaction@868cb0840c23d4b8
#[tokio::test]
async fn an_echoed_encrypted_variable_is_redacted_everywhere_but_reaches_the_process() {
    // 经过 1 / 应该看到 1: the command echoes the sealed variable and a literal one. The
    // device process sees both真实 values; every engine surface shows the sealed one masked.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    const SECRET: &str = "sealed-env-value-0123456789";
    const LITERAL: &str = "plain-literal-value";
    let exec = json!({"env": {"AW_SECRET": engine.seal(SECRET), "AW_PLAIN": LITERAL}});
    // The command writes the real secret to a file (proving the process received it) and
    // prints both variables to stdout.
    let command = r#"printf '%s' "$AW_SECRET" > received.txt; printf 'secret=%s plain=%s\n' "$AW_SECRET" "$AW_PLAIN""#;
    let model = Model::start(vec![("echo-secret", json!({"command": command}))]).await;
    let session = engine.run_with(&model, &root, &cwd, "echo-secret", "unattended", exec).await;
    let db = open_db(&root);
    let row = until(|| {
        let rows = endings(&db);
        rows.into_iter().find(|row| row["call_id"] == "echo-secret")
    }).await;
    assert_eq!(row["outcome"], "completed", "{row}");
    // The tool result the model reads: secret masked, literal kept.
    assert_eq!(row["message"]["content"], "secret=[redacted] plain=plain-literal-value\n");
    // The device process really received the secret: it wrote it to a file verbatim.
    assert_eq!(fs::read_to_string(cwd.join("received.txt")).unwrap(), SECRET);
    // No journal row of any kind carries the secret plaintext (the config stores it sealed).
    let rows: Vec<(String, Value)> = {
        let mut statement = db.prepare("SELECT type, content FROM journal WHERE session_id = ?1").unwrap();
        statement.query_map([&session], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap().map(Result::unwrap)
            .map(|(kind, content)| (kind, serde_json::from_str::<Value>(&content).unwrap())).collect()
    };
    for (kind, value) in &rows {
        assert!(!holds(value, SECRET), "journal `{kind}` carries the secret plaintext");
    }
    // The model request never carried it either.
    let seen = model.seen.lock().await;
    for request in seen.iter() {
        assert!(!holds(request, SECRET), "a model request carries the secret plaintext");
    }
    drop(seen);
    engine.stop().await;
}

// @scenario secret-output-redaction@868cb0840c23d4b8
#[tokio::test]
async fn a_background_command_secret_is_masked_in_the_notification_and_log_stream() {
    // 经过 4 / 应该看到 4: a command that goes to the background prints the sealed value;
    // the settlement notification summary and the product log stream both mask it.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let cwd = root.join("work");
    fs::create_dir(&cwd).unwrap();
    let engine = Engine::start_with_master(&root, shell_engine_ops(), None, Some(master())).await;
    const SECRET: &str = "background-secret-xyz";
    let exec = json!({"env": {"AW_SECRET": engine.seal(SECRET)}});
    // Short foreground budget forces background; a marker signals the gate loop is running,
    // then the gate holds it past the budget; on release it prints the secret and exits.
    let command = format!(r#": > started-marker; i=0; while [ ! -f release ] && [ "$i" -lt 400 ]; do /bin/sleep .05; i=$((i+1)); done; printf 'before\n'; printf 'leak=%s\n' "$AW_SECRET"; printf 'after\n'; /bin/sleep .3 # {SECRET}"#);
    let model = Model::start(vec![("bg-secret", json!({"command": command, "timeout_ms": 1000}))]).await;
    let session = engine.run_with(&model, &root, &cwd, "bg-secret", "unattended", exec).await;
    let db = open_db(&root);
    let row = until(|| {
        let rows = endings(&db);
        rows.into_iter().find(|row| row["call_id"] == "bg-secret")
    }).await;
    let background = &row["background_process"];
    let process_id = background["process_id"].as_str().unwrap().to_owned();
    assert_eq!(background["command"], command.replace(SECRET, "[redacted]"));
    // Wait until the background command is really at the gate, then release it.
    until(|| cwd.join("started-marker").try_exists().unwrap().then_some(())).await;
    fs::write(cwd.join("release"), "go").unwrap();
    // Wait for the settlement notification to be read into the journal (the run ends and
    // consumes the inbox, so the durable record is the input.received row).
    let body = until(|| {
        let rows: Vec<String> = db.prepare(
            "SELECT content FROM journal WHERE session_id = ?1 AND type = 'input.received'")
            .unwrap().query_map([&session], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect();
        rows.into_iter().find(|content| content.contains(&process_id) && content.contains("Process "))
    }).await;
    assert!(!body.contains(SECRET), "the notification summary carries the secret: {body}");
    assert!(body.contains("[redacted]"), "the secret was masked in the summary: {body}");
    assert!(body.contains("before") && body.contains("after"), "ordinary output kept: {body}");
    // The product log stream masks it too.
    let log = engine.client.post(format!("{}/v1/sessions/processes/log", engine.endpoint))
        .bearer_auth(&engine.token)
        .json(&json!({"session_id": session, "agent_id": "m", "process_id": process_id, "offset": 0}))
        .send().await.unwrap();
    assert_eq!(log.status(), reqwest::StatusCode::OK);
    let text = log.text().await.unwrap();
    assert!(!text.contains(SECRET), "the log stream carries the secret: {text}");
    assert!(text.contains("[redacted]"), "the log stream masked the secret: {text}");
    engine.stop().await;
}