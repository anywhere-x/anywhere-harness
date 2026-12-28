//! DV-18 through the Engine, local Device and SQLite.
//!
//! Every run uses the real processes and fixture files. Timed delivery tests
//! wait only to create the two intended arrival times. The journal, mailbox
//! and files establish when the other prerequisites are met:
// @scenario bash-inbox-yield@9cdf159fe66ec94d
//!
//! * the command announces that it started by writing its PID and a marker line;
//! * the synthetic message is sent only once that marker exists, and it counts as
//!   "arrived mid-run" only once its own unique `request_id` is durable in the inbox while
//!   the same message is still unread (no `input.received` for it yet);
//! * the command is released by writing a file, so the same process continues and
//!   finishes on its own;
//! * "before the 30 second budget" is a measured elapsed time against the tool default the
//!   fixture asks for, never a sleep in the test.
//!
//! The `/bin/sleep .05` inside each command is the command polling a release file, exactly
//! as `live_output.rs` and the parent fixture already do. That is the command waiting on a
//! condition, not the test waiting on a duration.
//!
//! The Engine exposes no observable "yield was accepted" receipt to a product caller, so
//! nothing here claims one. Whether the Device's grace expired before the command exited is
//! a Device-layer question; the contrast below only holds the Engine to facts a caller can
//! see — the tool result, its declaration and the registration table.

use super::*;

/// Send a follow-up user message while a Run is in flight.
///
/// The parent's `Engine::run_as` owns the config literal that opened the session. This
/// module may not extend that `impl` block, so the follow-up repeats the same config shape
/// and the same two `Bash` rules so each complete declaration keeps the
/// session's existing permissions.
fn followup_config(model: &Model, root: &Path, cwd: &Path, presence: &str) -> Value {
    json!({
        "agent":{"name":"m","model_policy":{"model_id":"fixture-model"},"tools":["Bash"]},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
            "base_url":model.endpoint,"max_retries":0}],
        "devices":{"list":[{"id":"host-ref","type":"local","root":root}]},
        "workspaces":{"active":"current","list":[{"id":"current","path":cwd,"device":"host-ref"}]},
        "permission":{"presence":presence,"attitude":"proceed","description":"Fixture sandbox",
            "paths":{"write":{"allow":["{workspace}"]},"read":{"deny":["{workspace}/private-fixture"]}},
            "rules":[{"tools":"Bash","agents":"*","match":{"command_contains":"ask-marker"},"decision":"ask","reason":"Fixture approval"},
                {"tools":"Bash","agents":"*","match":{"command_contains":"deny-marker"},"decision":"deny","reason":"Fixture denial"}]}
    })
}

/// Every journal fact of agent `m`, in commit order.
fn facts(db: &Connection, session: &str) -> Vec<(String, Value)> {
    db.prepare(
        "SELECT type, content FROM journal
         WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq",
    )
    .unwrap()
    .query_map([session], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })
    .unwrap()
    .map(|row| {
        let (kind, raw) = row.unwrap();
        (kind, serde_json::from_str(&raw).unwrap())
    })
    .collect()
}

/// Position of the single fact of one type, if it exists yet.
fn fact_at(db: &Connection, session: &str, kind: &str) -> Option<usize> {
    facts(db, session)
        .into_iter()
        .position(|(name, _)| name == kind)
}

/// Position of the `input.received` that carries one exact request id.
///
/// The message's own request id is the unique key; no inbox content predicate is copied.
fn received_at(db: &Connection, session: &str, request_id: &str) -> Option<usize> {
    facts(db, session)
        .into_iter()
        .position(|(kind, body)| kind == "input.received" && body["request_id"] == request_id)
}

/// Whether this exact message is already durable in the inbox, still unconsumed.
fn message_enqueued(db: &Connection, session: &str, request_id: &str) -> bool {
    db.query_row(
        "SELECT EXISTS (SELECT 1 FROM inbox
           WHERE session_id = ?1 AND agent_id = 'm' AND request_id = ?2)",
        rusqlite::params![session, request_id],
        |row| row.get::<_, bool>(0),
    )
    .unwrap()
}

/// The single `tool.ended` for one call, once it exists.
fn ended(db: &Connection, session: &str, call: &str) -> Option<Value> {
    facts(db, session)
        .into_iter()
        .find(|(kind, body)| kind == "tool.ended" && body["call_id"] == call)
        .map(|(_, body)| body)
}

fn dispatched(db: &Connection, session: &str, call: &str) -> bool {
    facts(db, session)
        .into_iter()
        .any(|(kind, body)| kind == "tool.dispatched" && body["call_id"] == call)
}

/// The registered background row joined to its own `tool.ended` declaration.
fn registration(db: &Connection, session: &str) -> [String; 6] {
    db.query_row(
        "SELECT b.call_id, b.device_id, b.stable_device_id, b.runtime_instance_id,
                b.workspace_id, b.note
         FROM background_process AS b JOIN journal AS j USING (session_id, agent_id)
         WHERE b.session_id = ?1 AND b.agent_id = 'm' AND j.type = 'tool.ended'
           AND b.process_id = json_extract(j.content, '$.background_process.process_id')
           AND b.call_id = json_extract(j.content, '$.background_process.execution_call_id')",
        [session],
        |row| {
            Ok([
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ])
        },
    )
    .unwrap()
}

fn registered_count(db: &Connection, session: &str) -> i64 {
    db.query_row(
        "SELECT count(*) FROM background_process WHERE session_id = ?1",
        [session],
        |row| row.get(0),
    )
    .unwrap()
}

/// Wait until this exact message is durable in the inbox and still unread, then return.
///
/// Both halves are the caller-visible facts: the inbox row proves admission, and the
/// absence of `input.received` proves the Run has not consumed it yet — so the message was
/// genuinely waiting while the command held the foreground.
async fn until_message_waiting(db: &Connection, session: &str, request_id: &str) {
    until(|| {
        (message_enqueued(db, session, request_id)
            && received_at(db, session, request_id).is_none())
        .then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_foreground_command_yields_to_an_inbox_message_and_the_same_process_finishes() {
    check_inbox_handoff(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn the_inbox_is_still_probed_after_ten_seconds_of_foreground_execution() {
    check_inbox_handoff(Duration::from_secs(10)).await;
}

async fn check_inbox_handoff(delay: Duration) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    fs::write(work.join("private-fixture"), "synthetic restricted bytes").unwrap();

    let engine = Engine::start(&root, true).await;
    // The fixture never passes `timeout_ms`, so the declared budget is the tool default of
    // 30 seconds (the parent fixture pins that default in its Bash schema assertion).
    // "Before the budget" below is a measured elapsed time bounded well inside it.
    let call = "inbox-yield";
    let message = "inbox-followup";
    // Started marker, then a release-file barrier. `SECONDS` only bounds a hung fixture;
    // it is not the test's timing source.
    let command = "printf '%s\\n' \"$$\" > started-pid || exit 11\n\
         printf 'started\\n' || exit 12\n\
         SECONDS=0\n\
         while [ ! -f release ] && [ \"$SECONDS\" -lt 25 ]; do /bin/sleep .05; done\n\
         test -f release || exit 15\n\
         printf '%s\\n' \"$$\" > resumed-pid || exit 16\n\
         printf 'finished\\n' || exit 17";
    let model = Model::start(vec![(
        call,
        json!({"intent":"Wait for the fixture gate","command":command}),
    )])
    .await;
    let session = engine.run(&model, &root, &work).await;
    let db = open_db(&root);

    // The command must really be running before a message can arrive "mid-run": the file
    // the command writes and the dispatch row the Engine commits both say so.
    let original = until(|| pid(&work.join("started-pid"))).await;
    let deliver_at = Instant::now() + delay;
    until(|| dispatched(&db, &session, call).then_some(())).await;
    // The message arrives at this elapsed time. Every readiness condition is
    // checked by polling its own fact before or after the scheduled delivery.
    tokio::time::sleep_until(deliver_at).await;
    assert!(
        !message_enqueued(&db, &session, message),
        "the synthetic message must not already be waiting"
    );
    assert_eq!(
        rustix::process::test_kill_process(original),
        Ok(()),
        "the command is live before the message is sent"
    );
    assert!(
        ended(&db, &session, call).is_none(),
        "the tool has not settled yet"
    );

    // A real product session sends a user message into the running Run.
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":message,
            "input":{"kind":"message","text":"A synthetic user message arrives while the command runs."},
            "config":followup_config(&model, &root, &work, "unattended")}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":message}));

    // The message is durable and unread while the tool still holds the foreground.
    until_message_waiting(&db, &session, message).await;
    assert!(
        ended(&db, &session, call).is_none(),
        "the command still holds the foreground when the message is admitted"
    );
    let observed_at = Instant::now();

    // The declaration the Device makes when the inbox made the command give way.
    let end = until(|| ended(&db, &session, call)).await;
    let elapsed = observed_at.elapsed();
    // A yield is the 0.5 s probe plus at most a 5 s grace, so a correct handoff lands far
    // sooner than the 30 s budget; 15 s is half the budget and leaves the budget-timeout
    // arm (which would end at the 25 s command self-limit) clearly outside it.
    assert!(
        elapsed < Duration::from_secs(15),
        "an inbox yield must land well before the 30 s budget, took {elapsed:?}"
    );
    let Some(background) = end
        .get("background_process")
        .filter(|value| value.is_object())
    else {
        panic!("an inbox message that arrives mid-run must produce a handoff declaration: {end}");
    };
    assert_eq!(
        background["reason"], "inbox",
        "a message admitted mid-run is an inbox yield, not a budget one: {end}"
    );
    assert_eq!(end["outcome"], "completed");
    assert_eq!(end["message"]["metadata"]["backgrounded"], true);
    assert_eq!(end["message"]["metadata"]["timed_out"], false);
    let process_id = background["process_id"]
        .as_str()
        .expect("an inbox yield declares the process it handed over")
        .to_owned();
    assert!(!process_id.is_empty());
    assert_eq!(background["execution_call_id"], call);
    assert_eq!(background["device_id"], "host-ref");
    assert_eq!(background["workspace"], "current");
    assert_eq!(background["note"], "Wait for the fixture gate");

    // The tool result tells the model why, and only why (DV-18).
    let content = end["message"]["content"].as_str().unwrap();
    let log_path = background["log_path"].as_str().unwrap();
    let log_uri = anywhere_engine_store::resource_locator::device_file_uri("host-ref", log_path).unwrap();
    assert_eq!(background["log_uri"], log_uri);
    assert_eq!(
        content.lines().filter(|line| !line.is_empty()).collect::<Vec<_>>(),
        [
            "started",
            "A new inbox message arrived. The command yielded to the background.",
            &format!("Process ID {process_id}"),
            &format!("Log path {log_uri}"),
        ],
        "the command output and handoff facts must not include instructions"
    );

    // The registration is the same one a budget handoff writes (BP-02), joined to the
    // declaration by process id and call id.
    assert_eq!(
        json!(registration(&db, &session)),
        json!([
            call,
            "host-ref",
            background["stable_device_id"],
            background["runtime_instance_id"],
            "current",
            background["note"],
        ])
    );
    assert_eq!(
        registered_count(&db, &session),
        1,
        "one handoff, one registration"
    );

    // The handoff restarted nothing: the same PID is still the one running.
    assert_eq!(rustix::process::test_kill_process(original), Ok(()));
    fs::write(work.join("release"), "go").unwrap();
    let resumed = until(|| pid(&work.join("resumed-pid"))).await;
    assert_eq!(
        resumed, original,
        "the backgrounded process is the original one"
    );

    // And it finishes on its own, with its output reaching the log the Engine handed out.
    assert_eq!(
        Path::new(log_path).parent().unwrap(),
        root.join("process-logs")
    );
    until(|| {
        (fs::read_to_string(log_path)
            .unwrap_or_default()
            .contains("finished"))
        .then_some(())
    })
    .await;
    until(|| {
        (rustix::process::test_kill_process(original) == Err(rustix::io::Errno::SRCH)).then_some(())
    })
    .await;

    // The live registration is removed after the verified exit. The declaration
    // remains visible under the same process and call identifiers.
    until(|| (registered_count(&db, &session) == 0).then_some(())).await;
    assert_eq!(
        facts(&db, &session)
            .into_iter()
            .filter(|(kind, body)| kind == "tool.ended" && body["call_id"] == call)
            .count(),
        1
    );
    let listing = engine
        .post("/v1/sessions/processes/directory", json!({"session_id":session}))
        .await;
    let records = listing["history"]["entries"].as_array().expect("process records");
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(record["process_id"], process_id);
    assert_eq!(record["call_id"], call);
    assert_eq!(record["state"], "completed");
    assert_eq!(record["registered"], false);
    engine.stop().await;
    drop(model);
}

#[tokio::test]
async fn a_real_background_completion_makes_the_foreground_command_yield() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;

    let producer = "completion-producer";
    let first_model = Model::start(vec![(producer, json!({
        "intent":"Wait in the background until the second command starts",
        "timeout_ms":1500,
        "command":"while [ ! -f release-producer ]; do /bin/sleep .05; done; printf 'producer done\\n'"
    }))]).await;
    let session = engine.run(&first_model, &root, &work).await;
    let db = open_db(&root);
    let producer_end = until(|| ended(&db, &session, producer)).await;
    assert_eq!(producer_end["background_process"]["reason"], "budget");
    let producer_id = producer_end["background_process"]["process_id"].as_str().unwrap();
    until(|| fact_at(&db, &session, "run.ended")).await;
    assert_eq!(registered_count(&db, &session), 1);

    let call = "when-producer-finishes";
    let foreground = Model::start(vec![(call, json!({
        "intent":"Hold the foreground until the process notification arrives",
        "command":"printf '%s\\n' \"$$\" > waiting-pid; while [ ! -f release-foreground ]; do /bin/sleep .05; done; printf 'foreground done\\n'"
    }))]).await;
    let receipt = engine.post("/sessions/inputs/submit", json!({
        "session_id":session,"request_id":"start-waiting-command",
        "input":{"kind":"message","text":"Start the waiting command."},
        "config":followup_config(&foreground, &root, &work, "unattended")
    })).await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":"start-waiting-command"}));
    let original = until(|| pid(&work.join("waiting-pid"))).await;
    until(|| dispatched(&db, &session, call).then_some(())).await;
    assert!(ended(&db, &session, call).is_none());

    // Only the producer completes while the foreground is waiting. The Engine
    // must settle the verified registration and enqueue the real BP-03 notice.
    fs::write(work.join("release-producer"), "go").unwrap();
    let notice = until(|| {
        db.query_row(
            "SELECT request_id FROM inbox WHERE session_id = ?1 AND agent_id = 'm'
               AND kind = 'background_process' AND json_extract(origin, '$.process_id') = ?2
               AND json_extract(origin, '$.outcome') = 'completed'",
            rusqlite::params![session, producer_id], |row| row.get::<_, String>(0),
        ).optional().unwrap()
    }).await;
    assert!(received_at(&db, &session, &notice).is_none());
    let end = until(|| ended(&db, &session, call)).await;
    assert_eq!(end["background_process"]["reason"], "inbox");
    assert_eq!(rustix::process::test_kill_process(original), Ok(()));
    fs::write(work.join("release-foreground"), "go").unwrap();
    let position = until(|| received_at(&db, &session, &notice)).await;
    assert!(facts(&db, &session).into_iter().take(position).any(|(kind, body)| {
        kind == "tool.ended" && body["call_id"] == call
    }));
    let log_path = end["background_process"]["log_path"].as_str().unwrap();
    until(|| fs::read_to_string(log_path).ok().filter(|text| text.contains("foreground done"))).await;
    engine.stop().await;
}

/// The tool result of one call, as the model received it in `request`.
fn tool_result<'a>(request: &'a Value, call: &str) -> &'a str {
    request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call_output" && item["call_id"] == call)
        .and_then(|item| item["output"].as_str())
        .unwrap_or_else(|| panic!("the model must receive the result of {call}"))
}

/// BL-13. `resolved` is the model's only basis for telling "what I waited for has
/// arrived" from "something else arrived". It must say all of this.
fn assert_resolved_hint(hint: &str) {
    for fragment in [
        "Any inbox message ends the wait",
        "a user message, a subagent report or a background-process notice",
        "does not say that the source you were waiting for has replied",
        "next step",
    ] {
        assert!(hint.contains(fragment), "BL-13: resolved hint must state {fragment:?}: {hint}");
    }
}

// @proves A-06 A-07 BL-13 M-11
// @scenario wait-mailbox-gates@168718ea87f29732
#[tokio::test]
async fn a_user_message_ends_an_inbox_wait_opened_for_a_background_process() {
    // The case from practice. The agent waits on a source that is not the user (a
    // registered background process, A-07 kind 4). Nothing of that source arrives;
    // the user writes instead. The wait ends at once, and nothing in the result may
    // read as "the awaited source has replied".
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let producer = "awaited-producer";
    let wait = "wait-for-producer";
    let message = "user-interjects";
    let model = Model::start_with_tool_rounds(
        vec![
            // Round 1: start the process the agent will wait for.
            vec![(
                producer,
                "Bash",
                json!({"intent":"Wait in the background until released","timeout_ms":1500,
                    "command":"while [ ! -f release-producer ]; do /bin/sleep .05; done; printf 'producer done\\n'"}),
            )],
            // Round 2: wait on the inbox for that process.
            vec![(
                wait,
                "WaitMailbox",
                json!({"wait_for":"等待进程结果","timeout_ms":60000}),
            )],
            // Round 3: the wait has ended; the model only needs to receive the result.
            vec![],
        ],
        None,
    )
    .await;
    let session = engine
        .run_with_tools(&model, &root, &work, "user-ends-wait", "unattended", Value::Null,
            Some(json!(["Bash", "WaitMailbox"])))
        .await;
    let db = open_db(&root);
    let producer_end = until(|| ended(&db, &session, producer)).await;
    assert_eq!(producer_end["background_process"]["reason"], "budget");
    assert_eq!(registered_count(&db, &session), 1);

    // The wait opens on the registered process and suspends the agent.
    until(|| fact_at(&db, &session, "wait.started")).await;
    assert!(fact_at(&db, &session, "wait.ended").is_none());
    assert_eq!(registered_count(&db, &session), 1, "the awaited process is still running");

    // The user writes while the agent is suspended.
    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":message,
            "input":{"kind":"message","text":"A user message sent while the agent waits for the process."},
            "config":followup_config(&model, &root, &work, "unattended")}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":message}));

    // Any inbox message ends the wait (A-06); the process never reported.
    let ended_wait = until(|| {
        facts(&db, &session)
            .into_iter()
            .find(|(kind, _)| kind == "wait.ended")
    })
    .await;
    assert_eq!(ended_wait.1["outcome"], "resolved");
    let tool_end = until(|| ended(&db, &session, wait)).await;
    assert_eq!(tool_end["outcome"], "completed");
    assert_eq!(registered_count(&db, &session), 1, "the awaited source has not reported");

    // The result the model reads says what it does and does not mean (BL-13).
    // The third model request is proven by a durable fact: the step that read the
    // result in has started.
    until(|| (facts(&db, &session).iter().filter(|(kind, _)| kind == "step.started").count() >= 3)
        .then_some(())).await;
    let requests = model.seen.lock().await;
    assert!(requests.len() >= 3, "the model must have received the wait result");
    let output = tool_result(&requests[2], wait);
    // Same shape `wait_mailbox.rs` reads: the envelope, then the JSON body.
    let body = output
        .strip_prefix("<tool-result ")
        .and_then(|rest| rest.split_once('>'))
        .map(|(_, body)| body)
        .unwrap_or_else(|| panic!("tool result envelope: {output}"));
    let body = body.strip_suffix("</tool-result>").unwrap_or_else(|| panic!("tool result envelope: {output}"));
    let result: Value = serde_json::from_str(body)
        .unwrap_or_else(|error| panic!("resolved result must be JSON ({error}): {body:?}"));
    assert_eq!(result["status"], "resolved");
    assert_resolved_hint(result["hint"].as_str().expect("BL-13: resolved carries a hint"));

    // The user's message is read in at the step boundary carrying mid_run (M-11),
    // and no report of the awaited source was ever delivered.
    let wire = requests[2]["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["role"] == "user" && item["content"].to_string().contains("user message sent while"))
        .expect("the user's message is read in at the next step boundary")["content"]
        .as_str()
        .unwrap();
    assert!(wire.starts_with("<user received_at=") && wire.contains(" mid_run=\"true\""), "{wire}");
    // The intake fact declares the kind of what it read (IB-04): the opening
    // message, the environment notice, and the user's message — nothing else.
    let kinds: Vec<String> = facts(&db, &session)
        .into_iter()
        .filter(|(kind, _)| kind == "input.received")
        .filter_map(|(_, body)| body["kind"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(kinds.iter().filter(|kind| kind.as_str() == "user_message").count(), 2, "{kinds:?}");
    assert!(kinds.iter().all(|kind| matches!(kind.as_str(), "user_message" | "system_notice")), "{kinds:?}");
    drop(requests);
    fs::write(work.join("release-producer"), "go").unwrap();
    until(|| fact_at(&db, &session, "run.ended")).await;
    engine.stop().await;
    drop(model);
}

#[tokio::test]
async fn a_quiet_runtime_end_notification_is_read_after_the_command_settles() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let call = "quiet-runtime-boundary";
    let message = "runtime-quiet-notice";
    let model = Model::start(vec![(call, json!({
        "intent":"Keep the foreground through the budget",
        "timeout_ms":10_000,
        "command":"printf '%s\\n' \"$$\" > quiet-pid; while [ ! -f release-quiet ]; do /bin/sleep .05; done"
    }))]).await;
    let session = engine.run(&model, &root, &work).await;
    let db = open_db(&root);
    let original = until(|| pid(&work.join("quiet-pid"))).await;
    until(|| dispatched(&db, &session, call).then_some(())).await;
    // Seed the settled inbox fact without terminating the current Device. A
    // runtime-end notice concerns an earlier Device, while this Run is still live.
    let origin = json!({"process_id":"old-process", "device_id":"host-ref", "call_id":"old-call",
        "outcome":"lost", "reason":"runtime_ended", "stable_device_id":"old-device",
        "runtime_instance_id":"old-runtime"});
    let writer = Connection::open_with_flags(root.join("fixture.db"), OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    writer.busy_timeout(Duration::from_secs(2)).unwrap();
    writer.execute(
        "INSERT INTO inbox (session_id, agent_id, source_key, request_id, kind, title, body,
             wake, config, source_principal, origin, product_id)
         SELECT session_id, agent_id, ?2, ?2, 'background_process', 'Runtime ended', 'Fixture runtime ended',
             0, '{}', '{}', ?3, product_id FROM view_agent WHERE session_id = ?1 AND agent_id = 'm'",
        rusqlite::params![session, message, origin.to_string()],
    ).unwrap();
    drop(writer);
    until_message_waiting(&db, &session, message).await;
    assert!(ended(&db, &session, call).is_none());

    let end = until(|| ended(&db, &session, call)).await;
    assert_eq!(end["background_process"]["reason"], "budget");
    assert_eq!(rustix::process::test_kill_process(original), Ok(()));
    let position = until(|| received_at(&db, &session, message)).await;
    assert!(facts(&db, &session).into_iter().take(position).any(|(kind, body)| {
        kind == "tool.ended" && body["call_id"] == call
    }));
    assert!(!message_enqueued(&db, &session, message));
    fs::write(work.join("release-quiet"), "go").unwrap();
    engine.stop().await;
}

#[tokio::test]
async fn a_command_released_after_the_message_is_enqueued_still_ends_without_a_handoff() {
    // The grace-side fact a product caller can actually observe: once the message is
    // durable, the command can still end by itself and hand its whole result back with no
    // registration. There is no observable "yield accepted" receipt, so nothing here waits
    // on one; whether the Device's 5 s grace expired first is the Device layer's assertion.
    //
    // The release is driven by the file fence *after* the delivery fact, never by a sleep,
    // and only then is the completion awaited — inside a bound far below the 30 s budget.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let call = "grace-window";
    let message = "grace-followup";
    let command = "printf '%s\\n' \"$$\" > control-pid || exit 11\n\
         printf 'control-started\\n' || exit 12\n\
         SECONDS=0\n\
         while [ ! -f control-release ] && [ \"$SECONDS\" -lt 25 ]; do /bin/sleep .05; done\n\
         test -f control-release || exit 15\n\
         printf 'control-finished\\n' || exit 16";
    let model = Model::start(vec![(
        call,
        json!({"intent":"Finish after the release fence","command":command}),
    )])
    .await;
    let session = engine.run(&model, &root, &work).await;
    let db = open_db(&root);

    let original = until(|| pid(&work.join("control-pid"))).await;
    until(|| dispatched(&db, &session, call).then_some(())).await;

    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":message,
            "input":{"kind":"message","text":"A synthetic user message arrives while the command waits."},
            "config":followup_config(&model, &root, &work, "unattended")}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":message}));

    // Barrier: this exact message is durable and still unread, and the tool is open.
    until_message_waiting(&db, &session, message).await;
    assert!(ended(&db, &session, call).is_none());

    // Release only now, from the fence the delivery fact established.
    fs::write(work.join("control-release"), "go").unwrap();
    // Bounded well below the 30 s budget: a natural finish, not a budget expiry.
    let end = timeout(
        Duration::from_secs(15),
        until(|| ended(&db, &session, call)),
    )
    .await
    .expect("once the message is enqueued the command must still be able to end by itself");

    assert_eq!(end["outcome"], "completed");
    assert_eq!(
        end["message"]["content"], "control-started\ncontrol-finished\n",
        "the whole output is handed back exactly once"
    );
    assert_eq!(end["message"]["metadata"]["exit_code"], 0);
    assert_eq!(end["message"]["metadata"]["backgrounded"], false);
    assert_eq!(end["message"]["metadata"]["timed_out"], false);
    assert!(
        end.get("background_process").is_none(),
        "a command that returns must not declare a process: {end}"
    );
    assert_eq!(registered_count(&db, &session), 0);
    until(|| {
        (rustix::process::test_kill_process(original) == Err(rustix::io::Errno::SRCH)).then_some(())
    })
    .await;

    engine.stop().await;
    drop(model);
}

#[tokio::test]
async fn a_command_that_settles_before_any_message_arrives_reports_no_handoff() {
    // Deterministic control (scenario step 6): the tool settles before a message is
    // admitted, so no handoff may be declared, nothing may be registered, and the message
    // is read only at a following step boundary — after `tool.ended`, not inside it.
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    let engine = Engine::start(&root, true).await;
    let call = "settles-first";
    let message = "late-followup";
    let model = Model::start(vec![(
        call,
        json!({"intent":"Finish immediately","command":"printf 'done-first\\n'"}),
    )])
    .await;
    let session = engine.run(&model, &root, &work).await;
    let db = open_db(&root);

    let end = until(|| ended(&db, &session, call)).await;
    assert_eq!(end["outcome"], "completed");
    assert_eq!(end["message"]["content"], "done-first\n");
    assert_eq!(end["message"]["metadata"]["backgrounded"], false);
    assert!(end.get("background_process").is_none(), "{end}");
    assert_eq!(registered_count(&db, &session), 0);
    let tool_end_at = fact_at(&db, &session, "tool.ended").unwrap();

    let receipt = engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":message,
            "input":{"kind":"message","text":"A message that arrives after the command already finished."},
            "config":followup_config(&model, &root, &work, "unattended")}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":message}));

    // The message is read after the tool settled, so it could never have caused a yield.
    let received = until(|| received_at(&db, &session, message)).await;
    assert!(
        tool_end_at < received,
        "the message must be read after tool.ended, not inside the tool window"
    );
    assert_eq!(registered_count(&db, &session), 0);
    assert_eq!(
        facts(&db, &session)
            .into_iter()
            .filter(|(kind, body)| kind == "tool.ended" && body["call_id"] == call)
            .count(),
        1
    );

    engine.stop().await;
    drop(model);
}
