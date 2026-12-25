use std::panic::{AssertUnwindSafe, resume_unwind};

use super::*;
use futures_util::{FutureExt, StreamExt};

struct Stream {
    bytes: futures_util::stream::BoxStream<'static, Result<Bytes, reqwest::Error>>,
    pending: Vec<u8>,
}

impl Stream {
    async fn open(engine: &Engine, session: &str) -> Self {
        let opening = engine.post("/sessions/timeline/read", json!({"session_id":session,"agent_id":"m"})).await;
        let response = engine.client.post(format!("{}/sessions/updates/subscribe", engine.endpoint))
            .bearer_auth(&engine.token)
            .json(&json!({
                "session_id":session,"agent_id":"m","observation_cursor":opening["observation_cursor"],
            }))
            .send().await.unwrap().error_for_status().unwrap();
        Self { bytes: response.bytes_stream().boxed(), pending: Vec::new() }
    }

    async fn next(&mut self) -> (String, Value) {
        loop {
            if let Some(end) = self.pending.windows(2).position(|bytes| bytes == b"\n\n") {
                let frame = self.pending.drain(..end + 2).collect::<Vec<_>>();
                let text = String::from_utf8(frame).unwrap();
                if let (Some(kind), Some(data)) = (
                    text.lines().find_map(|line| line.strip_prefix("event: ")),
                    text.lines().find_map(|line| line.strip_prefix("data: ")),
                ) {
                    return (kind.to_owned(), serde_json::from_str(data).unwrap());
                }
            } else {
                let chunk = self.bytes.next().await.expect("Bash observation ended early").unwrap();
                self.pending.extend_from_slice(&chunk);
            }
        }
    }

    async fn output(&mut self, expected: &str, text: &mut String, call: &str) {
        let key = format!("live:tool_output:{call}");
        timeout(DEADLINE, async {
            loop {
                let (kind, data) = self.next().await;
                match kind.as_str() {
                    "live_snapshot" => {
                        if let Some(item) = data["items"].as_array().unwrap().iter().find(|item| item["item_id"] == key) {
                            let next = item["text"].as_str().unwrap_or("");
                            assert!(next.starts_with(text.as_str()), "command output must stay in order");
                            *text = next.to_owned();
                        }
                    }
                    // The frames are incremental: a put carries the entry whole (including
                    // its first fragment), an append carries the new fragment and the
                    // trimmed head's dropped count, folded locally the way the SDK does.
                    "live" => {
                        if let Some(item) = data["op"]["put"]["item"].as_object() {
                            if item["item_id"].as_str() == Some(key.as_str()) {
                                let next = item["text"].as_str().unwrap_or("");
                                assert!(next.starts_with(text.as_str()), "command output must stay in order");
                                *text = next.to_owned();
                            }
                        } else if let Some(append) = data["op"]["append"].as_object() {
                            if append["key"].as_str() == Some(key.as_str()) {
                                assert_eq!(append["field"], "text");
                                text.push_str(append["text"].as_str().unwrap_or(""));
                            }
                        }
                    }
                    _ => {}
                }
                if text.contains(expected) {
                    return;
                }
            }
        }).await.expect("actual command output while the process is waiting")
    }
}

// Live-output arm: the command stays behind a barrier until output is observed.
// @scenario tool-source-runtime@07f2e33ce74b337b
// @scenario bash-foreground-live-output@230ec60e748251f3
// @proves EX-05 R-09 SV-13
#[tokio::test]
async fn bash_streams_real_stdout_and_stderr_through_a_pause_and_reconnect() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let model = Model::start(vec![("live-fixture", json!({"timeout_ms":120000,
        "command":"printf 'first stdout\\n'; while [ ! -f release-one ]; do /bin/sleep .05; done; printf 'second stderr\\npause marker\\n' >&2; while [ ! -f release-two ]; do /bin/sleep .05; done; printf 'final marker\\n'"}))]).await;
    let session = engine.run(&model, &root, &work).await;
    let mut stream = Stream::open(&engine, &session).await;
    let mut output = String::new();
    stream.output("first stdout\n", &mut output, "live-fixture").await;
    assert_eq!(output, "first stdout\n");
    let db = open_db(&root);
    assert!(endings(&db).is_empty());
    fs::write(work.join("release-one"), "go").unwrap();
    stream.output("pause marker\n", &mut output, "live-fixture").await;
    assert_eq!(output, "first stdout\nsecond stderr\npause marker\n");
    drop(stream);
    let mut stream = Stream::open(&engine, &session).await;
    output.clear();
    stream.output("pause marker\n", &mut output, "live-fixture").await;
    assert_eq!(output, "first stdout\nsecond stderr\npause marker\n");
    assert!(endings(&db).is_empty());
    fs::write(work.join("release-two"), "go").unwrap();
    let rows = until(|| {
        let rows = endings(&db);
        (!rows.is_empty()).then_some(rows)
    }).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["message"]["content"], "first stdout\nsecond stderr\npause marker\nfinal marker\n");
    assert_eq!(rows[0]["message"]["metadata"]["backgrounded"], false);
    drop(stream);
    engine.stop().await;
}

#[tokio::test]
async fn bash_streams_twenty_lines_in_order_before_the_pause_is_released() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let call = "line-replay";
    // Poll the release files as in the two-barrier fixture above. The shell
    // also has a deadline in case the test runner cannot shut down the engine.
    let command = r#"
SECONDS=0
printf '%s\n' "$$" > original-pid || exit 1
wait_for_release() {
    while [ ! -f "$1" ]; do
        [ "$SECONDS" -lt 55 ] || exit 1
        /bin/sleep .05
    done
}
i=1
while [ "$i" -le 20 ]; do
    printf 'line %s\n' "$i"
    wait_for_release "release-line-$i"
    i=$((i + 1))
done
printf 'pause marker\n'
wait_for_release release-final
printf 'final marker\n'
"#;
    let model = Model::start(vec![(call, json!({"timeout_ms":60000,"command":command}))]).await;
    let engine = Engine::start(&root, true).await;
    // Shut down our Engine and Device before propagating any observation failure.
    let checks = AssertUnwindSafe(async {
        let session = engine.run(&model, &root, &work).await;
        let mut stream = Stream::open(&engine, &session).await;
        let db = open_db(&root);
        let mut output = String::new();
        let mut expected = String::new();
        for i in 1..=20 {
            let line = format!("line {i}\n");
            stream.output(&line, &mut output, call).await;
            expected.push_str(&line);
            assert_eq!(output, expected, "live output through line {i}");
            fs::write(work.join(format!("release-line-{i}")), "go").unwrap();
        }
        stream.output("pause marker\n", &mut output, call).await;
        expected.push_str("pause marker\n");
        assert_eq!(output, expected);
        let original = pid(&work.join("original-pid")).unwrap();
        assert_eq!(rustix::process::test_kill_process(original), Ok(()));
        assert!(endings(&db).is_empty());

        fs::write(work.join("release-final"), "go").unwrap();
        until(|| {
            db.query_row(
                "SELECT 1 FROM journal WHERE session_id=?1 AND type='run.ended'",
                [&session],
                |_| Ok(()),
            )
            .optional()
            .unwrap()
        })
        .await;
        let rows = endings(&db);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["call_id"], call);
        assert_eq!(rows[0]["outcome"], "completed");
        expected.push_str("final marker\n");
        assert_eq!(rows[0]["message"]["content"], expected);
        assert_eq!(rows[0]["message"]["metadata"]["backgrounded"], false);
        assert_eq!(rows[0]["message"]["metadata"]["exit_code"], 0);
    })
    .catch_unwind()
    .await;
    engine.stop().await;
    if let Some(original) = pid(&work.join("original-pid")) {
        until(|| {
            (rustix::process::test_kill_process(original) == Err(rustix::io::Errno::SRCH))
                .then_some(())
        })
        .await;
    }
    if let Err(panic) = checks {
        resume_unwind(panic);
    }
}

// @proves DV-18 DV-32
// @scenario bash-inbox-yield@f15ce22422724ea0
#[tokio::test]
async fn real_bash_handoff_continues_at_the_foreground_byte_cursor() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let model = Model::start(vec![("handoff", json!({"timeout_ms":4000,
        "command":"printf '%s\\n' \"$$\" > original-pid; printf '前\\n'; while [ ! -f release ]; do /bin/sleep .05; done; printf '%s\\n' \"$$\" > resumed-pid; printf 'background\\n'; exec /bin/sleep 30"}))]).await;
    let session = engine.run(&model, &root, &work).await;
    let mut stream = Stream::open(&engine, &session).await;
    let mut output = String::new();
    stream.output("前\n", &mut output, "handoff").await;
    let original = pid(&work.join("original-pid")).unwrap();
    let db = open_db(&root);
    let end = until(|| endings(&db).into_iter().next()).await;
    assert_eq!(end["background_process"]["reason"], "budget");
    let process_id = end["background_process"]["process_id"].as_str().unwrap();
    let content = end["message"]["content"].as_str().unwrap();
    assert!(content.contains("Foreground budget expired. The command moved to the background."));
    assert!(content.lines().any(|line| line == format!("Process ID {process_id}")));
    let log_url = format!("{}/v1/sessions/processes/log", engine.endpoint);
    let response = engine.client.post(log_url).bearer_auth(&engine.token)
        .json(&json!({"session_id":session,"agent_id":"m","process_id":process_id,"call_id":"handoff","offset":output.len()}))
        .send().await.unwrap().error_for_status().unwrap();
    let mut logs = Stream { bytes: response.bytes_stream().boxed(), pending: Vec::new() };
    fs::write(work.join("release"), "go").unwrap();
    let (kind, chunk) = timeout(DEADLINE, logs.next()).await.unwrap();
    assert_eq!(kind, "log");
    assert_eq!(chunk, json!({"base_offset":4,"next_offset":15,"data":"background\n"}));
    assert_eq!(pid(&work.join("resumed-pid")), Some(original));
    let stopped = engine.post("/v1/sessions/processes/stop", json!({
        "session_id":session,"agent_id":"m","process_id":process_id,"call_id":"handoff"
    })).await;
    assert_eq!(stopped["status"], "stopped");
    drop(logs);
    drop(stream);
    engine.stop().await;
}

#[tokio::test]
async fn closing_the_local_runtime_reclaims_an_observed_long_budget_child() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let model = Model::start(vec![("long-running", json!({"timeout_ms":120000,
        "command":"printf '%s\\n' \"$$\" > child-pid; printf 'waiting to close\\n'; exec /bin/sleep 100"}))]).await;
    let session = engine.run(&model, &root, &work).await;
    let mut stream = Stream::open(&engine, &session).await;
    stream.output("waiting to close\n", &mut String::new(), "long-running").await;
    let child = pid(&work.join("child-pid")).unwrap();
    drop(stream);
    timeout(Duration::from_secs(15), engine.stop()).await.expect("an observed command must not hold the Engine until its budget expires");
    until(|| rustix::process::test_kill_process(child).is_err().then_some(())).await;
}

// @scenario secret-output-redaction@868cb0840c23d4b8
#[tokio::test]
async fn live_output_masks_a_declared_secret_even_across_fragments() {
    // CF-29: the live stream redacts the sealed value as it is observed; a secret split across
    // output fragments is held back and never shown in half. The final result is masked too.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start_with_master(&root, super::shell_engine_ops(), None, Some(super::master())).await;
    const SECRET: &str = "live-stream-secret-9876543210";
    const CALL: &str = "live-secret";
    const REDACTED_OUTPUT: &str =
        "lead\ntoken=[redacted]\ntail\npadding-line-one\npadding-line-two\npadding-line-three\n";
    let exec = json!({"env": {"AW_SECRET": engine.seal(SECRET)}});
    let command = r#"
SECONDS=0
wait_for_release() {
    while [ ! -f "$1" ]; do
        [ "$SECONDS" -lt 20 ] || exit 1
        /bin/sleep .05
    done
}
printf 'lead\n'
wait_for_release release-output
printf 'token=%s\n' "$AW_SECRET"
printf 'tail\n'
printf 'padding-line-one\npadding-line-two\npadding-line-three\n'
wait_for_release release-exit
"#;
    let model = Model::start(vec![(CALL, json!({"command": command, "timeout_ms": 120000}))]).await;
    let checks = AssertUnwindSafe(async {
        let session = engine.create_session(CALL).await;
        let mut stream = Stream::open(&engine, &session).await;
        let (kind, snapshot) = timeout(DEADLINE, stream.next()).await.expect("opening live snapshot");
        assert_eq!(kind, "live_snapshot");
        assert_eq!(snapshot["items"], json!([]));
        engine.submit_with_tools(&session, &model, &root, &work, CALL, "unattended", exec, None).await;

        let mut output = String::new();
        stream.output("lead\n", &mut output, CALL).await;
        assert!(!output.contains(SECRET));
        fs::write(work.join("release-output"), "go").unwrap();
        stream.output("padding-line-three\n", &mut output, CALL).await;
        assert!(!output.contains(SECRET), "the live stream carried the secret: {output:?}");
        assert!(output.contains("[redacted]"), "the live stream masked the secret: {output:?}");
        assert!(output.starts_with("lead\n") && output.contains("tail\n"), "ordinary output kept: {output:?}");
        assert_eq!(output, REDACTED_OUTPUT);

        let db = open_db(&root);
        // A command receipt can end live reads, so release the shell only after the final frame.
        assert!(endings(&db).is_empty());
        fs::write(work.join("release-exit"), "go").unwrap();
        let rows = until(|| {
            let rows = endings(&db);
            (!rows.is_empty()).then_some(rows)
        }).await;
        assert_eq!(rows[0]["message"]["content"], REDACTED_OUTPUT);
        assert_eq!(rows[0]["outcome"], "completed");
    }).catch_unwind().await;
    engine.stop().await;
    if let Err(panic) = checks {
        resume_unwind(panic);
    }
}
